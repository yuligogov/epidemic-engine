"""Compute and upsert the hourly Phase 3 feature rows and outbreak labels."""

import argparse
import os
from datetime import datetime, timedelta, timezone

import psycopg2
import psycopg2.extras
from pyspark import StorageLevel
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T
from pyspark.sql.window import Window

import contract
import quality

CUTOFF = "2026-11-10T00:30:00Z"
REGIONS = ("Austin", "Boston", "Chicago", "NYC", "Seattle")
TEAM = os.environ.get("TEAM", "team02")

EVENT_TYPES = (
    "general_health_report",
    "clinic_visit",
    "emergency_incident",
    "vaccination",
    "symptom_report",
    "hospital_admission",
)
LIVE_TOPICS = tuple(f"events.{TEAM}.{event_type}" for event_type in EVENT_TYPES)
HISTORY_TOPIC = f"events.{TEAM}.history"
OUTBREAK_STATUS_TOPIC = f"events.{TEAM}.outbreak_status"
ALERTS_TOPIC = f"events.{TEAM}.alerts"

FEATURE_COLUMNS = (
    "general_health_report",
    "clinic_visit",
    "emergency_incident",
    "vaccination",
    "symptom_report",
    "hospital_admission",
    "admissions_per_report",
    "min_beds",
    "avg_beds",
    "severe_share",
    "sniffles_share",
    "transported",
)

EVENT_SCHEMA = T.StructType(
    [
        T.StructField("event_id", T.StringType()),
        T.StructField("event_type", T.StringType()),
        T.StructField("timestamp", T.StringType()),
        T.StructField("region", T.StringType()),
        T.StructField("patient_id", T.StringType()),
        T.StructField("report_id", T.StringType()),
        T.StructField("visit_id", T.StringType()),
        T.StructField("incident_id", T.StringType()),
        T.StructField("vaccination_id", T.StringType()),
        T.StructField("admission_id", T.StringType()),
        T.StructField("available_beds", T.DoubleType()),
        T.StructField("severity", T.StringType()),
        T.StructField("suspected_pathogen", T.StringType()),
        T.StructField("transported_to_hospital", T.BooleanType()),
        T.StructField("age", T.IntegerType()),
    ]
)

STATUS_SCHEMA = T.StructType(
    [
        T.StructField("region", T.StringType()),
        T.StructField("hour", T.StringType()),
        T.StructField("status", T.StringType()),
        T.StructField("released_at", T.StringType()),
        T.StructField("source", T.StringType()),
    ]
)

FEATURE_TABLE_COLUMNS = ("region", "hour", "source") + FEATURE_COLUMNS
STATUS_TABLE_COLUMNS = ("region", "hour", "status", "released_at", "source")
STATUS_LOG_COLUMNS = STATUS_TABLE_COLUMNS


def _contract_identity(event):
    return contract.identity(event.asDict(recursive=True))


_IDENTITY_UDF = F.udf(_contract_identity, T.StringType())


def _register_identity_modules(spark: SparkSession):
    spark.sparkContext.addPyFile(os.path.abspath(__file__))
    spark.sparkContext.addPyFile(os.path.abspath(contract.__file__))


def prepare_events(kafka_records: DataFrame, source: str) -> DataFrame:
    """Parse routed or history events, make identities, and apply live cutoff."""
    if source not in ("live", "history"):
        raise ValueError("source must be 'live' or 'history'")
    kafka_records.sparkSession.conf.set("spark.sql.session.timeZone", "UTC")
    parsed = kafka_records.select(
        F.from_json(
            F.col("value").cast("string"),
            EVENT_SCHEMA,
            {"mode": "FAILFAST"},
        ).alias("event")
    ).select("event.*")
    if source == "history":
        _register_identity_modules(kafka_records.sparkSession)
        parsed = parsed.withColumn(
            "event_id",
            F.coalesce(
                F.col("event_id"),
                _IDENTITY_UDF(F.struct(*[F.col(name) for name in parsed.columns])),
            ),
        )
    events = (
        parsed
        .withColumn("event_timestamp", F.to_timestamp("timestamp"))
        .withColumn("hour", F.date_trunc("hour", F.col("event_timestamp")))
        .withColumn("source", F.lit(source))
    )
    required = (
        F.col("event_id").isNull()
        | (F.length(F.trim(F.col("event_id"))) == 0)
        | F.col("event_type").isNull()
        | (~F.col("event_type").isin(*EVENT_TYPES))
        | F.col("region").isNull()
        | (~F.col("region").isin(*REGIONS))
        | F.col("event_timestamp").isNull()
    )
    if events.filter(required).limit(1).count():
        raise ValueError("event is missing a required feature or identity field")
    if source == "live":
        events = events.filter(
            F.col("event_timestamp") >= F.to_timestamp(F.lit(CUTOFF))
        )
    return events.dropDuplicates(["event_id"]).persist(StorageLevel.MEMORY_AND_DISK)


def read_topic(spark: SparkSession, bootstrap: str, topic: str) -> DataFrame:
    if not bootstrap:
        raise ValueError("Kafka bootstrap servers must be non-empty")
    return (
        spark.read.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap)
        .option("subscribe", topic)
        .option("startingOffsets", "earliest")
        .option("endingOffsets", "latest")
        .load()
    )


def read_live_events(spark: SparkSession, bootstrap: str) -> DataFrame:
    return prepare_events(
        read_topic(spark, bootstrap, ",".join(LIVE_TOPICS)), "live"
    )


def read_history_events(spark: SparkSession, bootstrap: str) -> DataFrame:
    return prepare_events(read_topic(spark, bootstrap, HISTORY_TOPIC), "history")


def compute_features(
    events: DataFrame,
    source: str,
    start_hour=None,
    end_hour=None,
) -> DataFrame:
    """Return one row per region-hour, including zero-count regions.

    With no explicit range, the output spans the event hours present in the
    DataFrame. An explicit range is inclusive and permits an empty hour to
    produce a zero-count row for each region.
    """
    if source not in ("live", "history"):
        raise ValueError("source must be 'live' or 'history'")

    if (start_hour is None) != (end_hour is None):
        raise ValueError("start_hour and end_hour must be supplied together")
    if start_hour is None:
        bounds = events.agg(F.min("hour").alias("start"), F.max("hour").alias("end")).first()
        if bounds["start"] is None:
            raise ValueError("cannot infer feature hours from an empty event set")
        start_hour = bounds["start"]
        end_hour = bounds["end"]

    start_literal = (
        start_hour.strftime("%Y-%m-%dT%H:%M:%SZ")
        if hasattr(start_hour, "strftime")
        else str(start_hour)
    )
    end_literal = (
        end_hour.strftime("%Y-%m-%dT%H:%M:%SZ")
        if hasattr(end_hour, "strftime")
        else str(end_hour)
    )
    start_ts = F.to_timestamp(F.lit(start_literal))
    end_ts = F.to_timestamp(F.lit(end_literal))
    events.sparkSession.conf.set("spark.sql.session.timeZone", "UTC")

    hourly_events = events.filter(
        (F.col("hour") >= start_ts) & (F.col("hour") <= end_ts)
    )
    bed_event = F.col("event_type").isin(
        "clinic_visit", "symptom_report", "hospital_admission"
    )
    health_event = F.col("event_type").isin("symptom_report", "hospital_admission")
    pathogen_event = F.col("event_type").isin("symptom_report", "hospital_admission")
    grouped = (
        hourly_events.groupBy("region", "hour")
        .agg(
            *[
                F.sum(
                    F.when(F.col("event_type") == kind, F.lit(1)).otherwise(F.lit(0))
                )
                .cast("int")
                .alias(kind)
                for kind in EVENT_TYPES
            ],
            F.sum(
                F.when(
                    (F.col("event_type") == "hospital_admission")
                    & F.col("event_type").isNotNull(),
                    1,
                ).otherwise(0)
            )
            .cast("int")
            .alias("_admissions"),
            F.sum(
                F.when(F.col("event_type") == "symptom_report", 1).otherwise(0)
            )
            .cast("int")
            .alias("_symptom_reports"),
            F.min(F.when(bed_event, F.col("available_beds"))).cast("double").alias("min_beds"),
            F.avg(F.when(bed_event, F.col("available_beds"))).cast("double").alias("avg_beds"),
            F.sum(F.when(health_event, 1).otherwise(0)).cast("int").alias("_health_total"),
            F.sum(
                F.when(
                    health_event
                    & F.lower(F.trim(F.col("severity"))).isin("severe", "critical"),
                    1,
                ).otherwise(0)
            )
            .cast("int")
            .alias("_severe"),
            F.sum(F.when(pathogen_event, 1).otherwise(0)).cast("int").alias("_pathogen_total"),
            F.sum(
                F.when(
                    pathogen_event
                    & (F.col("suspected_pathogen") == "Zorbovian Sniffles"),
                    1,
                ).otherwise(0)
            )
            .cast("int")
            .alias("_sniffles"),
            F.sum(
                F.when(
                    (F.col("event_type") == "emergency_incident")
                    & (F.col("transported_to_hospital") == F.lit(True)),
                    1,
                ).otherwise(0)
            )
            .cast("int")
            .alias("transported"),
        )
        .withColumn(
            "admissions_per_report",
            F.when(
                F.col("_symptom_reports") > 0,
                F.col("_admissions").cast("double")
                / F.col("_symptom_reports").cast("double"),
            ),
        )
        .withColumn(
            "severe_share",
            F.when(
                F.col("_health_total") > 0,
                F.col("_severe").cast("double") / F.col("_health_total"),
            ),
        )
        .withColumn(
            "sniffles_share",
            F.when(
                F.col("_pathogen_total") > 0,
                F.col("_sniffles").cast("double") / F.col("_pathogen_total"),
            ),
        )
        .select(
            "region",
            "hour",
            *EVENT_TYPES,
            "admissions_per_report",
            "min_beds",
            "avg_beds",
            "severe_share",
            "sniffles_share",
            "transported",
        )
    )

    grid = (
        events.sparkSession.createDataFrame([(region,) for region in REGIONS], ["region"])
        .crossJoin(
            events.sparkSession.range(1).select(
                F.explode(
                    F.sequence(start_ts, end_ts, F.expr("INTERVAL 1 HOUR"))
                ).alias("hour")
            )
        )
    )
    return (
        grid.join(grouped, ["region", "hour"], "left")
        .fillna(0, subset=list(EVENT_TYPES) + ["transported"])
        .withColumn("source", F.lit(source))
        .select("region", "hour", "source", *FEATURE_COLUMNS)
    )


def prepare_statuses(kafka_records: DataFrame) -> DataFrame:
    """Parse every status record and validate its optional source."""
    kafka_records.sparkSession.conf.set("spark.sql.session.timeZone", "UTC")
    metadata_names = [
        name for name in ("timestamp", "partition", "offset") if name in kafka_records.columns
    ]
    # Keep Kafka's timestamp/partition/offset in the first select: the second
    # select can only see columns the first one kept. (Real Kafka input has
    # them; the unit tests' plain value-only frames did not.)
    parsed = kafka_records.select(
        F.from_json(
            F.col("value").cast("string"),
            STATUS_SCHEMA,
            {"mode": "FAILFAST"},
        ).alias("status"),
        *[F.col(name).alias(f"_kafka_{name}") for name in metadata_names],
    ).select(
        "status.*",
        *[f"_kafka_{name}" for name in metadata_names],
    )
    statuses = (
        parsed.withColumn("hour", F.to_timestamp("hour"))
        .withColumn("released_at", F.to_timestamp("released_at"))
    )
    invalid = (
        F.col("region").isNull()
        | (~F.col("region").isin(*REGIONS))
        | F.col("hour").isNull()
        | F.col("released_at").isNull()
        | F.col("status").isNull()
        | (~F.col("status").isin("LOW", "WATCH", "ALERT"))
        | (
            F.col("source").isNotNull()
            & (~F.col("source").isin("ai", "staff"))
        )
    )
    if statuses.filter(invalid).limit(1).count():
        raise ValueError("outbreak status is missing or has invalid fields")

    return statuses.select(
        *STATUS_TABLE_COLUMNS,
        *[f"_kafka_{name}" for name in metadata_names],
    ).persist(StorageLevel.MEMORY_AND_DISK)


def latest_statuses(statuses: DataFrame) -> DataFrame:
    """Keep the newest record in this Kafka snapshot for each region-hour."""
    order_columns = [F.col("released_at").desc()]
    metadata_names = [
        name[len("_kafka_") :]
        for name in statuses.columns
        if name.startswith("_kafka_")
    ]
    order_columns.extend(
        F.col(f"_kafka_{name}").desc()
        for name in ("timestamp", "offset", "partition")
        if name in metadata_names
    )
    window = Window.partitionBy("region", "hour").orderBy(*order_columns)
    return (
        statuses.withColumn("_rank", F.row_number().over(window))
        .filter(F.col("_rank") == 1)
        .drop("_rank")
        .select(*STATUS_TABLE_COLUMNS)
    )


def _postgres_settings():
    return {
        "host": os.environ.get("POSTGRES_HOST", "postgres"),
        "port": int(os.environ.get("POSTGRES_PORT", "5432")),
        "dbname": os.environ["POSTGRES_DB"],
        "user": os.environ["POSTGRES_USER"],
        "password": os.environ["POSTGRES_PASSWORD"],
    }


def merge_sql(
    table: str,
    columns: tuple,
    update_columns: tuple,
    timestamp_columns: tuple,
    include_computed_at: bool,
):
    """Build the staging merge for a feature or outbreak-status table."""
    insert_columns = ", ".join(columns)
    select_columns = ", ".join(
        f"{column}::timestamptz" if column in timestamp_columns else column
        for column in columns
    )
    updates = ", ".join(
        f"{column} = EXCLUDED.{column}" for column in update_columns
    )
    computed_column = ", computed_at" if include_computed_at else ""
    computed_value = ", now()" if include_computed_at else ""
    computed_update = (
        ", computed_at = EXCLUDED.computed_at" if include_computed_at else ""
    )
    released_at_guard = (
        " WHERE outbreak_status.released_at IS NULL"
        " OR outbreak_status.released_at <= EXCLUDED.released_at"
        if table == "outbreak_status"
        else ""
    )
    return (
        f"INSERT INTO {table} ({insert_columns}{computed_column}) "
        f"SELECT {select_columns}{computed_value} FROM {table}_staging "
        "ON CONFLICT (region, hour) DO UPDATE SET "
        f"{updates}{computed_update}{released_at_guard}"
    )


def _stage_and_merge(
    dataframe: DataFrame,
    table: str,
    columns: tuple,
    update_columns: tuple,
    timestamp_columns: tuple,
    include_computed_at: bool,
    settings: dict,
):
    url = (
        f"jdbc:postgresql://{settings['host']}:{settings['port']}/"
        f"{settings['dbname']}"
    )
    properties = {
        "user": settings["user"],
        "password": settings["password"],
        "driver": "org.postgresql.Driver",
    }
    stage = f"{table}_staging"
    staged = dataframe
    for column in timestamp_columns:
        staged = staged.withColumn(
            column,
            F.date_format(
                F.col(column), "yyyy-MM-dd'T'HH:mm:ss.SSSSSS'Z'"
            ),
        )
    staged.select(*columns).write.jdbc(
        url, stage, mode="overwrite", properties=properties
    )
    query = merge_sql(
        table,
        columns,
        update_columns,
        timestamp_columns,
        include_computed_at,
    )
    connection = psycopg2.connect(**settings)
    try:
        with connection:
            with connection.cursor() as cursor:
                cursor.execute(query)
                print(f"upserted {cursor.rowcount} rows into {table}", flush=True)
    finally:
        connection.close()


def write_features(rows: DataFrame, settings=None):
    """Write feature rows through a staging table and idempotent upsert."""
    settings = settings or _postgres_settings()
    _stage_and_merge(
        rows,
        "features_hourly",
        FEATURE_TABLE_COLUMNS,
        ("source",) + FEATURE_COLUMNS,
        ("hour",),
        True,
        settings,
    )


def write_statuses(rows: DataFrame, settings=None):
    """Write the status snapshot through a staging table and idempotent upsert."""
    settings = settings or _postgres_settings()
    _stage_and_merge(
        rows,
        "outbreak_status",
        STATUS_TABLE_COLUMNS,
        ("status", "released_at", "source"),
        ("hour", "released_at"),
        False,
        settings,
    )


def status_log_sql():
    """Build the append-only merge for every observed status release."""
    insert_columns = ", ".join(STATUS_LOG_COLUMNS)
    select_columns = ", ".join(
        "hour::timestamptz" if column == "hour" else
        "released_at::timestamptz" if column == "released_at" else column
        for column in STATUS_LOG_COLUMNS
    )
    return (
        f"INSERT INTO outbreak_status_log ({insert_columns}) "
        f"SELECT {select_columns} FROM outbreak_status_log_staging "
        "ON CONFLICT (region, hour, released_at, status) DO NOTHING"
    )


def write_status_log(rows: DataFrame, settings=None):
    """Persist every status release once, preserving the append-only history."""
    settings = settings or _postgres_settings()
    url = (
        f"jdbc:postgresql://{settings['host']}:{settings['port']}/"
        f"{settings['dbname']}"
    )
    properties = {
        "user": settings["user"],
        "password": settings["password"],
        "driver": "org.postgresql.Driver",
    }
    staged = rows
    for column in ("hour", "released_at"):
        staged = staged.withColumn(
            column,
            F.date_format(
                F.col(column), "yyyy-MM-dd'T'HH:mm:ss.SSSSSS'Z'"
            ),
        )
    staged.select(*STATUS_LOG_COLUMNS).write.jdbc(
        url, "outbreak_status_log_staging", mode="overwrite", properties=properties
    )
    connection = psycopg2.connect(**settings)
    try:
        with connection:
            with connection.cursor() as cursor:
                cursor.execute(status_log_sql())
                print(
                    f"logged {cursor.rowcount} outbreak status releases",
                    flush=True,
                )
    finally:
        connection.close()


def _hour_start(value):
    if value:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
        if parsed.tzinfo is None:
            raise ValueError("--hour must include a UTC offset")
        return parsed.astimezone(timezone.utc).replace(minute=0, second=0, microsecond=0)
    now = datetime.now(timezone.utc).replace(minute=0, second=0, microsecond=0)
    return now - timedelta(hours=1)


def event_stats(events: DataFrame) -> list:
    """Per region-hour event counts and field problems, for the quality checks.

    Each dict has ``region``, ``hour`` (UTC text), ``events``,
    ``missing_beds`` and ``bad_age``. Events are already deduplicated by
    prepare_events, so ``events`` matches the feature row's counts.
    """
    bed_event = F.col("event_type").isin(*quality.BED_EVENT_COLUMNS)
    return [
        row.asDict()
        for row in events.groupBy("region", "hour")
        .agg(
            F.count("*").cast("int").alias("events"),
            F.sum(
                F.when(bed_event & F.col("available_beds").isNull(), 1).otherwise(0)
            ).cast("int").alias("missing_beds"),
            F.sum(
                F.when(
                    F.col("age").isNull()
                    | (F.col("age") < 0)
                    | (F.col("age") > 120),
                    1,
                ).otherwise(0)
            ).cast("int").alias("bad_age"),
        )
        .withColumn("hour", F.date_format("hour", "yyyy-MM-dd'T'HH:mm:ss'Z'"))
        .collect()
    ]


def feature_dicts(rows: DataFrame) -> list:
    """Feature rows as dicts with ``hour`` as UTC text, for the quality checks."""
    return [
        row.asDict()
        for row in rows.withColumn(
            "hour", F.date_format("hour", "yyyy-MM-dd'T'HH:mm:ss'Z'")
        ).collect()
    ]


def write_features_with_quality(rows: DataFrame, verdicts: list, settings=None):
    """Store feature rows and their quality verdicts in one transaction.

    Inference decides only hours whose verdict passed, so the two must
    appear together: a feature row is never visible without its verdict.
    """
    settings = settings or _postgres_settings()
    url = (
        f"jdbc:postgresql://{settings['host']}:{settings['port']}/"
        f"{settings['dbname']}"
    )
    properties = {
        "user": settings["user"],
        "password": settings["password"],
        "driver": "org.postgresql.Driver",
    }
    staged = rows.withColumn(
        "hour", F.date_format(F.col("hour"), "yyyy-MM-dd'T'HH:mm:ss.SSSSSS'Z'")
    )
    staged.select(*FEATURE_TABLE_COLUMNS).write.jdbc(
        url, "features_hourly_staging", mode="overwrite", properties=properties
    )
    features_sql = merge_sql(
        "features_hourly",
        FEATURE_TABLE_COLUMNS,
        ("source",) + FEATURE_COLUMNS,
        ("hour",),
        True,
    )
    connection = psycopg2.connect(**settings)
    try:
        with connection:
            with connection.cursor() as cursor:
                cursor.execute(features_sql)
                print(f"upserted {cursor.rowcount} rows into features_hourly", flush=True)
                psycopg2.extras.execute_values(
                    cursor,
                    quality.UPSERT_SQL,
                    quality.upsert_values(verdicts),
                    template=quality.UPSERT_TEMPLATE,
                )
                failed = sum(1 for v in verdicts if not v["passed"])
                print(
                    f"stored {len(verdicts)} data_quality verdicts, {failed} failed",
                    flush=True,
                )
    finally:
        connection.close()


def kafka_publisher(spark: SparkSession, bootstrap: str):
    """A function that sends (key, value) pairs to the alerts topic with Spark."""

    def publish(messages):
        (
            spark.createDataFrame(messages, "key string, value string")
            .write.format("kafka")
            .option("kafka.bootstrap.servers", bootstrap)
            .option("topic", ALERTS_TOPIC)
            .save()
        )

    return publish


def check_and_write_live(spark, bootstrap, live, start=None, end=None, alert=True):
    """Compute live feature rows, check them, store both, and alert on failures.

    Returns the verdicts.
    """
    rows = compute_features(live, "live", start, end).persist(
        StorageLevel.MEMORY_AND_DISK
    )
    try:
        verdicts = quality.evaluate(feature_dicts(rows), event_stats(live))
        for verdict in verdicts:
            if not verdict["passed"]:
                quality.log("data quality failed", region=verdict["region"],
                            hour=verdict["hour"], reasons=verdict["reasons"],
                            measures=verdict["measures"])
        write_features_with_quality(rows, verdicts)
    finally:
        rows.unpersist()

    failed = [v for v in verdicts if not v["passed"]]
    if failed:
        connection = psycopg2.connect(**_postgres_settings())
        try:
            if alert:
                quality.raise_alerts(connection, kafka_publisher(spark, bootstrap), failed)
            else:
                summary = {
                    "region": "all",
                    "hour": (f"{min(v['hour'] for v in failed)} to "
                             f"{max(v['hour'] for v in failed)}"),
                    "passed": False,
                    "reasons": [f"{len(failed)} region-hours failed in a backfill; "
                                "see the data_quality table"],
                    "measures": {"failed": len(failed), "checked": len(verdicts)},
                }
                quality.raise_alerts(
                    connection, kafka_publisher(spark, bootstrap), [summary]
                )
        finally:
            connection.close()
    print(
        f"data quality: {len(verdicts) - len(failed)} passed, {len(failed)} failed",
        flush=True,
    )
    return verdicts


def run(spark: SparkSession, mode: str, bootstrap: str, hour=None):
    """Run a complete backfill or one hourly live feature batch."""
    statuses = prepare_statuses(read_topic(spark, bootstrap, OUTBREAK_STATUS_TOPIC))
    try:
        write_status_log(statuses)
        write_statuses(latest_statuses(statuses))
    finally:
        statuses.unpersist()

    if mode == "backfill":
        history = read_history_events(spark, bootstrap)
        try:
            write_features(compute_features(history, "history"))
        finally:
            history.unpersist()
        live = read_live_events(spark, bootstrap)
        try:
            # One summary alert, not one per failed hour of the whole history.
            check_and_write_live(spark, bootstrap, live, alert=False)
        finally:
            live.unpersist()
    elif mode == "hourly":
        start = _hour_start(hour)
        end = start
        live = read_live_events(spark, bootstrap)
        try:
            check_and_write_live(spark, bootstrap, live, start, end)
        finally:
            live.unpersist()
    else:
        raise ValueError("mode must be 'backfill' or 'hourly'")


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--mode", choices=("backfill", "hourly"), required=True)
    parser.add_argument(
        "--hour",
        help="UTC hour start to recompute (default: the last completed hour)",
    )
    args = parser.parse_args()
    bootstrap = os.environ.get(
        "KAFKA_BOOTSTRAP_SERVERS",
        f"kafka-{TEAM}-kafka-bootstrap:9092",
    )
    module_dir = os.path.dirname(os.path.abspath(__file__))
    python_paths = os.environ.get("PYTHONPATH", "").split(os.pathsep)
    if module_dir not in python_paths:
        os.environ["PYTHONPATH"] = os.pathsep.join(
            [module_dir] + [path for path in python_paths if path]
        )
    spark = (
        SparkSession.builder.appName(f"phase3-features-{args.mode}")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    try:
        run(spark, args.mode, bootstrap, args.hour)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
