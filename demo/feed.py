"""A stand-in for the class event feed: simulated health events for five cities.

The class project read events from a generator run by the course. This module
replaces it, so the pipeline can run anywhere. It writes the same three inputs
the course provided, in the format of docs/data-contract.md:

    raw              live events, including some broken ones and some duplicates
    history          14 days of clean events from before the live period
    outbreak_status  the true status of each region-hour, released later

Each city has a hidden outbreak level that rises and falls over time. The level
sets how many people report symptoms or go to hospital, how severe the cases
are, and how many beds are left. It also sets the true status: LOW, WATCH or
ALERT. The pipeline never sees the level, only the events.

Everything is random but seeded: the same start hour gives the same events.

    python demo/feed.py load                # 14 days of history and 3 live days
    python demo/feed.py stream --rate 2     # live events, 2 per second
"""

import argparse
import json
import math
import random
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "app"))

import topics  # noqa: E402

HISTORY_TOPIC = f"events.{topics.TEAM}.history"
STATUS_TOPIC = f"events.{topics.TEAM}.outbreak_status"

HISTORY_HOURS = 14 * 24
LIVE_HOURS = 72

# Events per hour when a city is calm. Outbreaks add to this.
REGIONS = {"Austin": 50, "Boston": 90, "Chicago": 95, "NYC": 100, "Seattle": 45}

# How often each event type appears, and how much an outbreak multiplies it.
EVENT_MIX = {
    "general_health_report": (0.22, 0.0),
    "clinic_visit": (0.24, 0.6),
    "emergency_incident": (0.14, 2.0),
    "vaccination": (0.16, 0.0),
    "symptom_report": (0.14, 2.5),
    "hospital_admission": (0.10, 4.0),
}

WATCH_LEVEL, ALERT_LEVEL = 0.35, 0.70
BROKEN_SHARE = 0.004      # events that break the contract
DUPLICATE_SHARE = 0.006   # events sent twice
AI_ERROR_SHARE = 0.04     # AI statuses that are wrong
STAFF_FIX_SHARE = 0.75    # wrong AI statuses that staff later correct

SYMPTOMS = ["uncontrollable_hiccups", "sleepy_socks", "brain_fizz",
            "sudden_craving_for_pickles", "random_giggling"]


def iso(moment):
    return moment.astimezone(timezone.utc).isoformat()


class Feed:
    """Simulated events and statuses, counted in hours from ``start``."""

    def __init__(self, start, seed=551):
        self.start = start
        self.seed = seed

    def level(self, region, hour_index):
        """The hidden outbreak level of a region, from 0 (calm) to 1."""
        rng = random.Random(f"{self.seed}-{region}")
        period = rng.uniform(75, 105)       # hours between outbreaks
        offset = rng.uniform(0, period)
        wave = math.cos(2 * math.pi * (hour_index + offset) / period)
        noise = random.Random(f"{self.seed}-{region}-{hour_index}").gauss(0, 0.04)
        return min(1.0, max(0.0, max(0.0, wave) ** 1.5 + noise))

    def status(self, region, hour_index):
        level = self.level(region, hour_index)
        return "ALERT" if level >= ALERT_LEVEL else "WATCH" if level >= WATCH_LEVEL else "LOW"

    def hour(self, hour_index, share=1.0):
        """Every clean event of one hour, in time order.

        ``share`` below 1 keeps only that part of the hour, to simulate an outage.
        """
        events = []
        begin = self.start + timedelta(hours=hour_index)
        for region, base in REGIONS.items():
            rng = random.Random(f"{self.seed}-events-{region}-{hour_index}")
            level = self.level(region, hour_index)
            for kind, (part, growth) in EVENT_MIX.items():
                expected = base * part * (1 + growth * level)
                count = max(0, round(rng.gauss(expected, math.sqrt(expected))))
                for _ in range(count):
                    moment = begin + timedelta(seconds=rng.uniform(0, 3599))
                    events.append(self.event(rng, kind, region, moment, level))
        events.sort(key=lambda event: event["timestamp"])
        return events[: round(len(events) * share)]

    @staticmethod
    def event(rng, kind, region, moment, level):
        """One event that satisfies docs/data-contract.md."""
        def number(prefix, digits=12):
            return f"{prefix}{rng.randrange(10 ** digits):0{digits}d}"

        severe = rng.random() < 0.15 + 0.45 * level
        severity = rng.choice(["severe", "critical"] if severe else ["mild", "moderate"])
        pathogen = ("Zorbovian Sniffles" if rng.random() < 0.25 + 0.6 * level
                    else rng.choice(["Giggle Pox", "Common Wobble"]))
        beds = max(0, round(rng.gauss(420 - 330 * level, 18)))
        event = {
            "event_type": kind,
            "timestamp": iso(moment),
            "patient_id": number("P", 6),
            "age": rng.randint(0, 99),
            "region": region,
            "source": "demo-feed",
            "schema_version": "1.1" if kind == "symptom_report" else "1.0",
        }
        if kind == "general_health_report":
            event.update(
                report_id=number("GHR"), bounce_index=round(rng.uniform(18, 40), 1),
                wobble_pressure_high=rng.randint(100, 160),
                wobble_pressure_low=rng.randint(60, 100),
                hops_per_minute=rng.randint(55, 110), glitter_level=rng.randint(120, 260),
                kazoo_habit=rng.choice(["never", "former", "daily"]),
                sprinkle_sensitivity=rng.choice(["none", "mild"]),
                overall_health_score=rng.randint(1, 10),
                last_checkup_days_ago=rng.randint(0, 700))
        elif kind == "clinic_visit":
            event.update(
                visit_id=number("V"), clinic_id=number("C", 2),
                visit_type=rng.choice(["routine", "follow_up", "emergency"]),
                primary_complaint=rng.choice(SYMPTOMS),
                toastiness_level=round(rng.uniform(97, 104), 1),
                diagnosis_code=number("ZDX", 3),
                prescribed_medication=rng.random() < 0.5,
                follow_up_required=rng.random() < 0.3, available_beds=beds)
        elif kind == "emergency_incident":
            transported = rng.random() < 0.45 + 0.45 * level
            event.update(
                incident_id=number("EI"), incident_type="acute_wobble_syndrome",
                severity=severity, response_time_minutes=round(rng.uniform(3, 25), 1),
                triage_level=rng.randint(1, 5), transported_to_hospital=transported,
                hospital_id=number("H", 2) if transported else None,
                outcome="admitted" if transported else "treated_on_scene")
        elif kind == "vaccination":
            event.update(
                vaccination_id=number("VAC"), vaccine_type="giggle_pox_booster",
                dose_number=rng.randint(1, 3), administered_at="mobile_unit",
                healthcare_provider_id=number("HP", 3), lot_number=number("LOT", 4),
                adverse_reaction=False, adverse_reaction_type=None)
        elif kind == "symptom_report":
            event.update(
                symptom_report_id=number("SR"), symptoms=rng.sample(SYMPTOMS, 2),
                duration_days=rng.randint(1, 14), severity=severity,
                suspected_pathogen=pathogen, available_beds=beds,
                reported_via=rng.choice(["web_portal", "phone"]))
        else:
            event.update(
                admission_id=number("HA"), hospital_id=number("H", 2),
                admission_reason=rng.choice(SYMPTOMS), suspected_pathogen=pathogen,
                severity=severity, expected_los_days=rng.randint(1, 12),
                fizz_level=round(rng.uniform(80, 99), 1),
                toastiness_level=round(rng.uniform(97, 104), 1), available_beds=beds)
        return event

    def live_messages(self, hour_index, share=1.0):
        """One hour as the raw topic sees it: with broken events and duplicates."""
        rng = random.Random(f"{self.seed}-mess-{hour_index}")
        for event in self.hour(hour_index, share):
            yield json.dumps(event)
            if rng.random() < DUPLICATE_SHARE:
                yield json.dumps(event)
            if rng.random() < BROKEN_SHARE:
                yield self.broken(rng, event)

    @staticmethod
    def broken(rng, event):
        """A copy of an event that breaks the contract in one of four ways."""
        event = dict(event)
        problem = rng.randrange(4)
        if problem == 0:
            del event["patient_id"]
        elif problem == 1:
            event["age"] = 150
        elif problem == 2:
            event["schema_version"] = "2.0"
        else:
            return json.dumps(event)[:-20]  # cut off: not valid JSON
        return json.dumps(event)

    def statuses(self, hour_index, live):
        """Every status release for one hour.

        History statuses were reviewed by staff and arrive 12 hours late. Live
        ones come from an AI after one hour; staff may correct them 18 hours later.
        """
        hour = self.start + timedelta(hours=hour_index)
        for region in REGIONS:
            truth = self.status(region, hour_index)
            record = {"region": region, "hour": iso(hour), "status": truth}
            if not live:
                yield {**record, "released_at": iso(hour + timedelta(hours=13))}
                continue
            rng = random.Random(f"{self.seed}-status-{region}-{hour_index}")
            wrong = rng.random() < AI_ERROR_SHARE
            if wrong:
                record["status"] = rng.choice(
                    [s for s in ("LOW", "WATCH", "ALERT") if s != truth])
            yield {**record, "source": "ai", "released_at": iso(hour + timedelta(hours=2))}
            if wrong and rng.random() < STAFF_FIX_SHARE:
                yield {**record, "status": truth, "source": "staff",
                       "released_at": iso(hour + timedelta(hours=20))}


def send(producer, topic, values):
    """Send text messages to a topic and wait for all of them. Returns the count."""
    failures, count = [], 0
    for value in values:
        while True:
            try:
                producer.produce(topic, value=value,
                                 on_delivery=lambda err, _m: err and failures.append(err))
                break
            except BufferError:
                producer.poll(0.5)
        producer.poll(0)
        count += 1
    if producer.flush(60) or failures:
        raise RuntimeError(f"feed could not deliver to {topic}: {failures[:1]}")
    return count


def wait_for_consumer_groups(limit=60):
    """A new Kafka needs a moment before it can remember what was already read."""
    from confluent_kafka import Consumer, KafkaException, TopicPartition
    import kafka_config

    consumer = Consumer({**kafka_config.connection(), "group.id": f"{topics.TEAM}-validate"})
    try:
        for _ in range(limit):
            try:
                consumer.committed([TopicPartition(topics.RAW_TOPIC, 0)], timeout=5)
                return
            except KafkaException:
                time.sleep(1)
        sys.exit("Kafka's consumer groups did not become ready")
    finally:
        consumer.close()


def load(producer):
    """Send the history, the live days up to this hour, and the released statuses."""
    now = datetime.now(timezone.utc)
    start = now.replace(minute=0, second=0, microsecond=0)
    feed = Feed(start - timedelta(hours=HISTORY_HOURS + LIVE_HOURS))
    history = range(HISTORY_HOURS)
    live = range(HISTORY_HOURS, HISTORY_HOURS + LIVE_HOURS)
    count = send(producer, HISTORY_TOPIC,
                 (json.dumps(event) for hour in history for event in feed.hour(hour)))
    print(f"history: {count:,} events")
    count = send(producer, topics.RAW_TOPIC,
                 (value for hour in live for value in feed.live_messages(hour)))
    print(f"live: {count:,} events")
    releases = [*(s for hour in history for s in feed.statuses(hour, live=False)),
                *(s for hour in live for s in feed.statuses(hour, live=True))]
    count = send(producer, STATUS_TOPIC,
                 (json.dumps(s) for s in releases
                  if datetime.fromisoformat(s["released_at"]) <= now))
    print(f"statuses: {count:,}")
    wait_for_consumer_groups()


def stream(producer, rate):
    """Send live events, one at a time, until stopped."""
    now = datetime.now(timezone.utc)
    feed = Feed(now.replace(minute=0, second=0, microsecond=0))
    rng = random.Random()
    kinds, weights = zip(*((kind, mix[0]) for kind, mix in EVENT_MIX.items()))
    print(f"sending {rate:g} events per second to {topics.RAW_TOPIC}; Ctrl+C stops")
    try:
        while True:
            now = datetime.now(timezone.utc)
            region = rng.choices(list(REGIONS), list(REGIONS.values()))[0]
            level = feed.level(region, int((now - feed.start).total_seconds() // 3600))
            event = feed.event(rng, rng.choices(kinds, weights)[0], region, now, level)
            value = Feed.broken(rng, event) if rng.random() < BROKEN_SHARE else json.dumps(event)
            producer.produce(topics.RAW_TOPIC, value=value)
            producer.poll(0)
            print(f"{event['timestamp'][11:19]}  {region:8} {event['event_type']}", flush=True)
            time.sleep(1 / rate)
    except KeyboardInterrupt:
        producer.flush(10)


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("command", choices=["load", "stream"])
    parser.add_argument("--rate", type=float, default=2, help="stream: events per second")
    args = parser.parse_args()

    from confluent_kafka import Producer
    import kafka_config

    producer = Producer({**kafka_config.connection(), "linger.ms": 20})
    load(producer) if args.command == "load" else stream(producer, args.rate)


if __name__ == "__main__":
    main()
