"""Write the analytics results to PostgreSQL and Redis.

PostgreSQL: each DataFrame is written to a staging table with Spark's JDBC
writer, then merged into the real table with INSERT ... ON CONFLICT DO UPDATE.
A rerun replaces rows with the same key instead of adding new ones.

Redis: one hash per region with its latest numbers, and a sorted set that
ranks regions by their lowest available beds. Both are rebuilt on every run.
"""

import os

import psycopg2
import redis
from pyspark.sql import functions as F

# Primary key columns and value columns of each table in k8s/schema.sql.
TABLES = {
    "region_severity_hourly": (
        ["region", "hour"],
        ["admissions", "symptom_reports", "admissions_per_report"],
    ),
    "event_counts_hourly": (
        ["region", "hour", "event_type"],
        ["events"],
    ),
    "bed_pressure_hourly": (
        ["region", "hour"],
        ["min_beds", "avg_beds", "reports"],
    ),
}


def postgres_settings():
    """Connection settings from the postgres-credentials Secret."""
    return {
        "host": os.environ.get("POSTGRES_HOST", "postgres"),
        "port": int(os.environ.get("POSTGRES_PORT", "5432")),
        "dbname": os.environ["POSTGRES_DB"],
        "user": os.environ["POSTGRES_USER"],
        "password": os.environ["POSTGRES_PASSWORD"],
    }


def merge_sql(table):
    """Build the statement that merges a staging table into its real table."""
    keys, values = TABLES[table]
    columns = keys + values
    select = ["hour::timestamptz" if c == "hour" else c for c in columns]
    updates = [f"{c} = EXCLUDED.{c}" for c in values]
    return (
        f"INSERT INTO {table} ({', '.join(columns)}, computed_at)\n"
        f"SELECT {', '.join(select)}, now() FROM {table}_staging\n"
        f"ON CONFLICT ({', '.join(keys)}) DO UPDATE SET\n"
        f"    {', '.join(updates)}, computed_at = EXCLUDED.computed_at"
    )


def write_postgres(results, settings):
    """Stage each analytics DataFrame, then merge all three in one transaction.

    ``hour`` must already be UTC text (see ``hour_as_text``).
    """
    url = f"jdbc:postgresql://{settings['host']}:{settings['port']}/{settings['dbname']}"
    jdbc_properties = {
        "user": settings["user"],
        "password": settings["password"],
        "driver": "org.postgresql.Driver",
    }

    for table in TABLES:
        results[table].write.jdbc(
            url, f"{table}_staging", mode="overwrite", properties=jdbc_properties
        )

    connection = psycopg2.connect(**settings)
    try:
        with connection, connection.cursor() as cursor:
            for table in TABLES:
                cursor.execute(merge_sql(table))
                print(f"merged {cursor.rowcount} rows into {table}", flush=True)
    finally:
        connection.close()


def latest_by_region(rows):
    """Keep only the newest hour of each region from a list of row dicts."""
    latest = {}
    for row in rows:
        region = row["region"]
        if region not in latest or row["hour"] > latest[region]["hour"]:
            latest[region] = row
    return latest


def region_state(event_counts, severity, bed_pressure):
    """Build the Redis hash for each region from the analytics rows.

    Each analytic contributes its own latest hour, so a region whose newest
    hour has no bed reports still shows its most recent bed numbers.
    """
    events_per_hour = {}
    for row in event_counts:
        key = (row["region"], row["hour"])
        events_per_hour[key] = events_per_hour.get(key, 0) + row["events"]

    latest_hour = {}
    for region, hour in events_per_hour:
        if region not in latest_hour or hour > latest_hour[region]:
            latest_hour[region] = hour

    latest_severity = latest_by_region(severity)
    latest_beds = latest_by_region(bed_pressure)

    state = {}
    for region, hour in latest_hour.items():
        fields = {
            "latest_hour": hour,
            "events_last_hour": events_per_hour[(region, hour)],
        }
        if region in latest_severity and latest_severity[region]["admissions_per_report"] is not None:
            fields["admissions_per_report"] = latest_severity[region]["admissions_per_report"]
        if region in latest_beds:
            fields["min_beds"] = latest_beds[region]["min_beds"]
            fields["avg_beds"] = round(latest_beds[region]["avg_beds"], 2)
        state[region] = fields
    return state


def write_redis(state, client):
    """Replace every region hash and the bed_pressure ranking in one transaction."""
    pipe = client.pipeline(transaction=True)
    for key in client.scan_iter("region:*"):
        pipe.delete(key)
    pipe.delete("bed_pressure")
    for region, fields in state.items():
        for field, value in fields.items():
            pipe.hset(f"region:{region}", field, value)
        if "min_beds" in fields:
            pipe.zadd("bed_pressure", {region: fields["min_beds"]})
    pipe.execute()
    print(f"wrote {len(state)} regions to Redis", flush=True)


def redis_client():
    """Connect with the password from the redis-credentials Secret."""
    return redis.Redis(
        host=os.environ.get("REDIS_HOST", "redis"),
        port=int(os.environ.get("REDIS_PORT", "6379")),
        password=os.environ["REDIS_PASSWORD"],
        decode_responses=True,
    )


def hour_as_text(df):
    """Turn ``hour`` into UTC text like 2026-11-10T00:00:00Z.

    Spark would otherwise convert it using the JVM's or Python's local time
    zone, which can differ from UTC on a laptop.
    """
    return df.withColumn("hour", F.date_format("hour", "yyyy-MM-dd'T'HH:mm:ss'Z'"))


def collect(df):
    return [row.asDict() for row in df.collect()]


def write_results(results):
    """Write the three analytics DataFrames to both stores."""
    # Cached so the Postgres write and the Redis collect use the same rows
    # instead of reading Kafka again.
    results = {table: hour_as_text(df).cache() for table, df in results.items()}
    write_postgres(results, postgres_settings())
    state = region_state(
        collect(results["event_counts_hourly"]),
        collect(results["region_severity_hourly"]),
        collect(results["bed_pressure_hourly"]),
    )
    write_redis(state, redis_client())
