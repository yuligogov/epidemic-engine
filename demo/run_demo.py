"""Run the whole Epidemic Engine once, on simulated data, and explain each step.

This is only the conductor. The work is done by the same programs that ran on
the class cluster (app/ and spark/app/). There, Kubernetes CronJobs and a
Tekton pipeline started them every hour. Here, this script starts them in the
same order, on about 17 days of simulated events, in a few minutes.

It also breaks the engine twice on purpose, a bad model and a data outage, to
show that it notices and recovers.

    docker compose run --rm demo
"""

import contextlib
import io
import json
import os
import subprocess
import sys
import time
from collections import Counter
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT / "app"), str(ROOT / "demo")]
os.environ.setdefault("LOOKBACK_HOURS", "96")  # the demo decides several days at once

import redis  # noqa: E402
from confluent_kafka import (  # noqa: E402
    Consumer, Producer, TopicPartition)
from confluent_kafka.admin import AdminClient, NewTopic  # noqa: E402

import db  # noqa: E402
import inference  # noqa: E402
import kafka_config  # noqa: E402
import topics  # noqa: E402
from feed import (  # noqa: E402
    HISTORY_HOURS, HISTORY_TOPIC, LIVE_HOURS, STATUS_TOPIC, Feed, send,
    wait_for_consumer_groups)

FIRST_PART = 30       # live hours that arrive before the first model is trained
OUTAGE_SHARE = 0.02   # part of the last hour that gets through the outage

started = time.monotonic()


# ------------------------------------------------------------ helpers ---

def title(number, text):
    elapsed = int(time.monotonic() - started)
    print(f"\n{'=' * 74}\n{number}. {text}   [{elapsed // 60}:{elapsed % 60:02d}]\n{'=' * 74}")


def say(text=""):
    print(f"  {text}" if text else "")


def run(*command):
    """Run one of the engine's programs. Returns what it printed."""
    result = subprocess.run([str(part) for part in command], cwd=ROOT, text=True,
                            stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    if result.returncode:
        print(result.stdout[-3000:], result.stderr[-6000:], sep="\n")
        sys.exit(f"stopped: {' '.join(map(str, command))} failed")
    return result.stdout


def spark(program, *args):
    return run("spark-submit", "--master", "local[4]", "--driver-memory", "2g",
               "--conf", "spark.ui.enabled=false",
               "--conf", "spark.sql.shuffle.partitions=8",
               ROOT / "spark" / "app" / program, *args)


def json_lines(output):
    return [json.loads(line) for line in output.splitlines() if line.startswith("{")]


def query(sql, values=None):
    conn = db.connect()
    try:
        with conn, conn.cursor() as cur:
            cur.execute(sql, values)
            return cur.fetchall() if cur.description else []
    finally:
        conn.close()


def table(rows, columns):
    """Print rows as a small table. ``columns`` maps headings to functions."""
    cells = [list(columns)] + [[str(get(row)) for get in columns.values()] for row in rows]
    widths = [max(len(line[i]) for line in cells) for i in range(len(columns))]
    for i, line in enumerate(cells):
        say("  ".join(cell.ljust(width) for cell, width in zip(line, widths)).rstrip())
        if i == 0:
            say("  ".join("-" * width for width in widths))


# ---------------------------------------------------- the engine's steps ---

def collect_and_route(run_name):
    """The Tekton pipeline: validate, then route and enrich."""
    checked = json_lines(run(sys.executable, "app/validate.py"))[-1]["counts"]
    run(sys.executable, "app/route_enrich.py", "--run-name", run_name)
    say(f"valid events:        {checked[topics.VALID_TOPIC]:>7,}")
    say(f"quarantined events:  {checked[topics.QUARANTINE_TOPIC]:>7,}")


def decide(producer):
    """One poll of the inference service. Returns how many decisions it made."""
    conn = db.connect()
    try:
        with contextlib.redirect_stdout(io.StringIO()):
            return inference.run_once(conn, producer)
    finally:
        conn.close()


def new_alerts(after_id):
    return query("SELECT * FROM alerts WHERE alert_id > %s ORDER BY alert_id", (after_id,))


def last_alert_id():
    return query("SELECT coalesce(max(alert_id), 0) AS id FROM alerts")[0]["id"]


def wait_for_stores(limit=120):
    """Wait until Kafka, PostgreSQL and Redis accept connections."""
    quiet = {**kafka_config.connection(), "log_level": 0}
    checks = {
        "Kafka": lambda: AdminClient(quiet).list_topics(timeout=3),
        "PostgreSQL": lambda: db.connect().close(),
        "Redis": lambda: redis_store().ping(),
    }
    for name, check in checks.items():
        while True:
            try:
                check()
                break
            except Exception as error:
                if time.monotonic() - started > limit:
                    sys.exit(f"{name} did not start within {limit} seconds: {error}")
                time.sleep(1)


def redis_store():
    return redis.Redis(host=os.environ["REDIS_HOST"], password=os.environ["REDIS_PASSWORD"],
                       decode_responses=True)


def short(version):
    return version if version.startswith("lr-staged") else version[:11]


# ---------------------------------------------------------------- demo ---

def main():
    now = datetime.now(timezone.utc).replace(minute=0, second=0, microsecond=0)
    feed = Feed(now - timedelta(hours=HISTORY_HOURS + LIVE_HOURS))
    print("Waiting for Kafka, PostgreSQL and Redis to start...")
    wait_for_stores()
    producer = Producer({**kafka_config.connection(), "linger.ms": 20})
    live = range(HISTORY_HOURS, HISTORY_HOURS + LIVE_HOURS)
    first, second, last = live[:FIRST_PART], live[FIRST_PART:-1], live[-1]

    def send_live(hours):
        events = send(producer, topics.RAW_TOPIC,
                      (value for h in hours for value in feed.live_messages(h)))
        send(producer, STATUS_TOPIC,
             (json.dumps(s) for h in hours for s in feed.statuses(h, live=True)
              if datetime.fromisoformat(s["released_at"]) <= datetime.now(timezone.utc)))
        return events

    title(1, "Create the Kafka topics and database tables")
    with db.connect() as conn, conn.cursor() as cur:
        cur.execute("SELECT to_regclass('decisions') IS NOT NULL AS used")
        if cur.fetchone()["used"]:
            sys.exit("The stores still hold an earlier run. Run 'docker compose down' first.")
        cur.execute((ROOT / "k8s" / "schema.sql").read_text(encoding="utf-8"))
    run(sys.executable, "app/create_topics.py", "--local")
    # In class the course created these two.
    extra = [NewTopic(name, partitions, 1, config={"retention.ms": "-1"})
             for name, partitions in ((HISTORY_TOPIC, 4), (STATUS_TOPIC, 1))]
    admin = AdminClient(kafka_config.connection())
    for future in admin.create_topics(extra).values():
        future.result()
    wait_for_consumer_groups()
    say(f"{len(topics.CREATED_TOPICS) + 3} topics and the PostgreSQL tables are ready.")

    title(2, "The feed sends events, faster than anyone reads them")
    count = send(producer, HISTORY_TOPIC,
                 (json.dumps(e) for h in range(HISTORY_HOURS) for e in feed.hour(h)))
    send(producer, STATUS_TOPIC,
         (json.dumps(s) for h in range(HISTORY_HOURS) for s in feed.statuses(h, live=False)))
    say(f"history, 14 days:    {count:>7,} events")
    count = send_live(first)
    say(f"live, {FIRST_PART} hours:      {count:>7,} events, some broken, some sent twice")
    say()
    run(sys.executable, "app/lag_check.py")
    for alert in new_alerts(0):
        if alert["kind"] == "consumer_lag":
            say(f"ALARM  {alert['message']}")

    title(3, "Validate every event, then route it by type")
    collect_and_route("demo-1")
    reasons = Counter()
    for reason in quarantine_reasons():
        reasons[reason] += 1
    say()
    say("Why events were quarantined:")
    for reason, times in reasons.most_common():
        say(f"  {times:>3} x {reason}")

    title(4, "Build features, train a model, and promote it if it passes")
    spark("features.py", "--mode", "backfill")
    rows = query("SELECT source, count(*) AS n FROM features_hourly GROUP BY 1 ORDER BY 1")
    say("Feature rows (one per city and hour): "
        + ", ".join(f"{r['n']:,} {r['source']}" for r in rows))
    trained = json_lines(spark("train.py"))[-1]
    score = trained["evaluation"]
    say(f"Trained {short(trained['version_id'])}. On its three held-out days:")
    say(f"  ALERT hours caught: {score['alert_recall']:.0%}     macro F1: {score['macro_f1']:.2f}")
    parity = next(line for line in json_lines(run(sys.executable, "app/promote.py"))
                  if line["msg"] == "parity check")
    say(f"Spark and the Python service agree on {parity['samples'] - parity['mismatches']}"
        f" of {parity['samples']} test rows, so the model is promoted.")
    say(f"The inference service made {decide(producer)} decisions.")
    good = trained["version_id"]

    title(5, "BREAK IT: a bad model goes live")
    before = last_alert_id()
    query((ROOT / "scripts" / "staged_bad_model.sql").read_text(encoding="utf-8")
          .replace("BEGIN;", "").replace("COMMIT;", ""))
    say("A model that answers ALERT every time was made active.")
    say(f"The feed sends the next {len(second)} hours: {send_live(second):,} events.")
    collect_and_route("demo-2")
    spark("features.py", "--mode", "backfill")
    say(f"The bad model made {decide(producer)} decisions.")
    say()
    say("Monitoring compares them with the true statuses that have arrived:")
    run(sys.executable, "app/monitor.py")
    for alert in new_alerts(before):
        if alert["kind"] == "model_accuracy":
            details = alert["details"]
            say(f"ALARM  right on {details['correct']} of {details['labeled']} decisions, "
                f"macro F1 {alert['value']:.2f} (limit {alert['threshold']:.2f})")
        elif alert["kind"] == "rollback":
            say(f"FIXED  rolled back to {short(alert['details']['to_version'])} by itself")
    active = query("SELECT version_id FROM active_model")[0]["version_id"]
    if active != good:
        sys.exit("stopped: monitoring did not roll back the bad model")

    title(6, "BREAK IT: the feed goes down for an hour")
    before = last_alert_id()
    hour_text = (feed.start + timedelta(hours=last)).strftime("%Y-%m-%dT%H:%M:%SZ")
    count = send(producer, topics.RAW_TOPIC, list(feed.live_messages(last, OUTAGE_SHARE)))
    say(f"Only {count} events arrive for {hour_text[11:16]} UTC.")
    collect_and_route("demo-3")
    spark("features.py", "--mode", "hourly", "--hour", hour_text)
    alarmed = [a for a in new_alerts(before) if a["kind"] == "data_quality"]
    for row in query("""SELECT region, measures FROM data_quality
                        WHERE hour = %s AND NOT passed ORDER BY region""", (hour_text,)):
        measures = row["measures"]
        say(f"ALARM  {row['region']}: {measures['events']} events, "
            f"normally about {measures['baseline_median']:.0f}")
    if len(alarmed) != 5:
        sys.exit("stopped: the outage should have raised one alarm per city")
    say(f"Decisions made for that hour: {decide(producer)}. No data, so no guess.")
    say()
    say(f"The feed comes back and resends the whole hour: {send_live([last])} events.")
    collect_and_route("demo-4")
    spark("features.py", "--mode", "hourly", "--hour", hour_text)
    say(f"Decisions made for that hour: {decide(producer)}")
    say()
    table(query("SELECT * FROM decisions WHERE hour = %s ORDER BY region", (hour_text,)), {
        "city": lambda r: r["region"],
        "decision": lambda r: r["decision"],
        "confidence": lambda r: f"{max(r['p_low'], r['p_watch'], r['p_alert']):.0%}",
        "main reasons": lambda r: ", ".join(f["feature"] for f in r["top_features"]),
    })

    title(7, "Analytics: answer the questions the engine was built for")
    spark("job.py")
    say("Which cities send the most patients to hospital per symptom report?")
    say("(PostgreSQL, last 24 hours)")
    severity = (ROOT / "queries" / "postgres_severity.sql").read_text(encoding="utf-8")
    table(query(severity), {
        "city": lambda r: r["region"],
        "admissions": lambda r: r["admissions"],
        "symptom reports": lambda r: r["symptom_reports"],
        "ratio": lambda r: r["admissions_per_report"],
    })
    say()
    say("Which cities have the fewest free beds right now? (Redis)")
    table(redis_store().zrange("bed_pressure", 0, -1, withscores=True),
          {"city": lambda r: r[0], "free beds": lambda r: int(r[1])})

    title(8, "Check the engine one last time")
    run(sys.executable, "app/lag_check.py")
    firing = query("""
        SELECT subject FROM (
            SELECT DISTINCT ON (kind, subject) subject, details->>'state' AS state
            FROM alerts WHERE kind IN ('consumer_lag', 'freshness')
            ORDER BY kind, subject, alert_id DESC) latest
        WHERE state = 'firing'""")
    say("Every lag and freshness alarm has cleared." if not firing
        else f"Still behind: {', '.join(r['subject'] for r in firing)}")
    double = query("""SELECT count(*) - count(DISTINCT (region, hour)) AS n FROM decisions""")
    say(f"Decisions stored: {query('SELECT count(*) AS n FROM decisions')[0]['n']}, "
        f"duplicates: {double[0]['n']}")
    counted = query("SELECT sum(events) AS n FROM event_counts_hourly")[0]["n"]
    expected = sum(len(feed.hour(h)) for h in live)
    say(f"Live events sent once each: {expected:,}. Counted by the engine: {counted:,}.")
    if firing or double[0]["n"] or counted != expected:
        sys.exit("The demo finished, but a final check did not match.")
    seconds = int(time.monotonic() - started)
    print(f"\nDone in {seconds // 60} min {seconds % 60} s. All data was simulated.")
    print("Clean up with: docker compose down")


def quarantine_reasons():
    """Every reason in the quarantine topic."""
    consumer = Consumer({**kafka_config.connection(), "group.id": "demo-viewer",
                         "enable.auto.commit": False})
    reasons = []
    try:
        for partition in range(topics.PARTITIONS):
            low, high = consumer.get_watermark_offsets(
                TopicPartition(topics.QUARANTINE_TOPIC, partition), timeout=20)
            if low == high:
                continue
            consumer.assign([TopicPartition(topics.QUARANTINE_TOPIC, partition, low)])
            while low < high:
                message = consumer.poll(10)
                if message is None or message.error():
                    raise RuntimeError("could not read the quarantine topic")
                reasons += json.loads(message.value())["reasons"]
                low = message.offset() + 1
    finally:
        consumer.close()
    return reasons


if __name__ == "__main__":
    main()
