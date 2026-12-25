"""Read routed Kafka events and compute the Phase 2 hourly analytics."""

import os

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

CUTOFF = "2026-11-10T00:30:00Z"
EVENT_TYPES = (
    "general_health_report",
    "clinic_visit",
    "emergency_incident",
    "vaccination",
    "symptom_report",
    "hospital_admission",
)

EVENT_SCHEMA = T.StructType(
    [
        T.StructField("event_id", T.StringType()),
        T.StructField("event_type", T.StringType()),
        T.StructField("region", T.StringType()),
        T.StructField("timestamp", T.StringType()),
        T.StructField("available_beds", T.IntegerType()),
    ]
)


def routed_topics(team=None):
    """Return the six event-type topic names for a team."""
    team = team or os.environ.get("TEAM", "team02")
    return [f"events.{team}.{event_type}" for event_type in EVENT_TYPES]


def prepare_events(kafka_records: DataFrame) -> DataFrame:
    """Parse, validate, deduplicate, and time-filter routed Kafka records."""
    kafka_records.sparkSession.conf.set("spark.sql.session.timeZone", "UTC")
    parsed = kafka_records.select(
        F.from_json(
            F.col("value").cast("string"),
            EVENT_SCHEMA,
            {"mode": "FAILFAST"},
        ).alias("event")
    ).select("event.*")

    events = parsed.withColumn("event_timestamp", F.to_timestamp("timestamp"))
    missing_required = (
        F.col("event_id").isNull()
        | (F.length(F.trim(F.col("event_id"))) == 0)
        | F.col("event_type").isNull()
        | (~F.col("event_type").isin(*EVENT_TYPES))
        | F.col("region").isNull()
        | (F.length(F.trim(F.col("region"))) == 0)
        | F.col("event_timestamp").isNull()
        | (
            F.col("event_type").isin(
                "clinic_visit", "symptom_report", "hospital_admission"
            )
            & F.col("available_beds").isNull()
        )
    )
    if events.filter(missing_required).limit(1).count():
        raise ValueError("routed event is missing or has invalid analytics fields")

    return (
        events.filter(F.col("event_timestamp") >= F.to_timestamp(F.lit(CUTOFF)))
        .dropDuplicates(["event_id"])
        .withColumn("hour", F.date_trunc("hour", F.col("event_timestamp")))
    )


def compute_analytics(events: DataFrame) -> dict:
    """Return the three analytics DataFrames keyed by their PostgreSQL table."""
    severity_events = events.filter(
        F.col("event_type").isin("hospital_admission", "symptom_report")
    )
    severity = (
        severity_events.groupBy("region", "hour")
        .agg(
            F.sum(
                F.when(F.col("event_type") == "hospital_admission", 1).otherwise(0)
            )
            .cast("int")
            .alias("admissions"),
            F.sum(
                F.when(F.col("event_type") == "symptom_report", 1).otherwise(0)
            )
            .cast("int")
            .alias("symptom_reports"),
        )
        .withColumn(
            "admissions_per_report",
            F.when(
                F.col("symptom_reports") > 0,
                F.col("admissions").cast("double") / F.col("symptom_reports"),
            ),
        )
        .select(
            "region", "hour", "admissions", "symptom_reports", "admissions_per_report"
        )
    )

    event_counts = (
        events.groupBy("region", "hour", "event_type")
        .agg(F.count("*").cast("int").alias("events"))
        .select("region", "hour", "event_type", "events")
    )

    bed_events = events.filter(
        F.col("event_type").isin("clinic_visit", "symptom_report", "hospital_admission")
    )
    bed_pressure = (
        bed_events.groupBy("region", "hour")
        .agg(
            F.min("available_beds").cast("int").alias("min_beds"),
            F.avg("available_beds").cast("double").alias("avg_beds"),
            F.count("*").cast("int").alias("reports"),
        )
        .select("region", "hour", "min_beds", "avg_beds", "reports")
    )

    return {
        "region_severity_hourly": severity,
        "event_counts_hourly": event_counts,
        "bed_pressure_hourly": bed_pressure,
    }


def read_and_compute(
    spark: SparkSession, kafka_bootstrap_servers: str, team=None
) -> dict:
    """Read the current routed-topic snapshot and compute its analytics."""
    if not kafka_bootstrap_servers:
        raise ValueError("kafka_bootstrap_servers must be non-empty")

    records = (
        spark.read.format("kafka")
        .option("kafka.bootstrap.servers", kafka_bootstrap_servers)
        .option("subscribe", ",".join(routed_topics(team)))
        .option("startingOffsets", "earliest")
        .option("endingOffsets", "latest")
        .load()
    )
    return compute_analytics(prepare_events(records))
