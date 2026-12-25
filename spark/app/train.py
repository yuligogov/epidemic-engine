"""Train, evaluate, and record a deterministic Phase 3 model version."""

import json
import math
import uuid
from datetime import datetime, time, timedelta, timezone

import psycopg2
import psycopg2.extras
from pyspark.ml.classification import LogisticRegression
from pyspark.ml.feature import (
    StandardScaler,
    StringIndexerModel,
    VectorAssembler,
)
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

import features

CLASSES = ("LOW", "WATCH", "ALERT")
FEATURE_NAMES = features.FEATURE_COLUMNS
HOLDOUT_DAYS = 3
PARITY_SAMPLE_COUNT = 50

MODEL_SETTINGS = {
    "regParam": 0.01,
    "elasticNetParam": 0.0,
    "maxIter": 100,
    "tol": 1e-6,
}


def jdbc_options(settings):
    url = (
        f"jdbc:postgresql://{settings['host']}:{settings['port']}/"
        f"{settings['dbname']}"
    )
    properties = {
        "user": settings["user"],
        "password": settings["password"],
        "driver": "org.postgresql.Driver",
    }
    return url, properties


def load_training_rows(spark: SparkSession, settings) -> tuple:
    """Load features, label them only with trusted statuses, and retain all features.

    Region-hours that failed their data-quality checks (the
    ``data_quality`` table) are left out. History rows have no verdict and
    are kept.
    """
    url, properties = jdbc_options(settings)
    feature_rows = spark.read.jdbc(url, "features_hourly", properties=properties)
    failed = (
        spark.read.jdbc(url, "data_quality", properties=properties)
        .filter(~F.col("passed"))
        .select("region", "hour")
    )
    feature_rows = feature_rows.join(failed, ["region", "hour"], "left_anti")
    statuses = spark.read.jdbc(url, "trusted_status", properties=properties)
    labeled = feature_rows.join(
        statuses.select("region", "hour", "status"),
        ["region", "hour"],
        "inner",
    )
    return labeled, feature_rows


def _utc_datetime(value):
    if value.tzinfo is None:
        return value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc)


def holdout_start_for(labeled: DataFrame):
    """Start at midnight UTC for the three latest distinct labeled days."""
    latest_days = (
        labeled.select(F.to_date("hour").alias("label_day"))
        .distinct()
        .orderBy(F.col("label_day").desc())
        .limit(HOLDOUT_DAYS)
    )
    earliest_held_out_day = latest_days.agg(F.min("label_day")).first()[0]
    if earliest_held_out_day is None:
        raise ValueError("no feature rows have arrived outbreak statuses")
    return datetime.combine(
        earliest_held_out_day,
        time.min,
        tzinfo=timezone.utc,
    )


def split_training_window(labeled: DataFrame):
    """Return sorted train/evaluation frames and their persisted time bounds."""
    holdout_start = holdout_start_for(labeled)
    bounds = labeled.agg(
        F.min("hour").alias("first"),
        F.max("hour").alias("last"),
    ).first()
    data_start = _utc_datetime(bounds["first"])
    data_end = _utc_datetime(bounds["last"]) + timedelta(hours=1)
    training = labeled.filter(
        F.col("hour") < F.lit(holdout_start.replace(tzinfo=None))
    )
    evaluation = labeled.filter(
        (
            F.col("hour")
            >= F.lit(holdout_start.replace(tzinfo=None))
        )
        & (F.col("hour") < F.lit(data_end.replace(tzinfo=None)))
    )
    if training.limit(1).count() == 0:
        raise ValueError("the labeled data window has no rows before the holdout")
    if evaluation.limit(1).count() == 0:
        raise ValueError("the three-day holdout has no labeled rows")
    return (
        training.orderBy("region", "hour").coalesce(1),
        evaluation.orderBy("region", "hour"),
        data_start,
        data_end,
        holdout_start,
    )


def calculate_fill_values(training: DataFrame) -> dict:
    """Use training-only feature means, with zero for an entirely missing column."""
    sums = {name: [] for name in FEATURE_NAMES}
    ordered = training.select("region", "hour", *FEATURE_NAMES).orderBy(
        "region", "hour"
    )
    for row in ordered.toLocalIterator():
        for name in FEATURE_NAMES:
            value = row[name]
            if value is not None and not math.isnan(float(value)):
                sums[name].append(float(value))
    return {
        name: math.fsum(values) / len(values) if values else 0.0
        for name, values in sums.items()
    }


def fill_missing(frame: DataFrame, fill_values: dict) -> DataFrame:
    for name in FEATURE_NAMES:
        value = F.col(name).cast("double")
        frame = frame.withColumn(
            name,
            F.when(value.isNull() | F.isnan(value), F.lit(fill_values[name]))
            .otherwise(value)
            .cast("double"),
        )
    return frame


def classification_metrics(actual_predictions):
    """Compute ALERT recall and macro F1 using the promotion evaluator's rules."""
    counts = {
        label: {"true_positive": 0, "false_positive": 0, "false_negative": 0}
        for label in CLASSES
    }
    for actual, predicted in actual_predictions:
        if actual not in counts or predicted not in counts:
            raise ValueError("training or evaluation contains an unknown status")
        if actual == predicted:
            counts[actual]["true_positive"] += 1
        else:
            counts[predicted]["false_positive"] += 1
            counts[actual]["false_negative"] += 1

    recalls = {}
    class_f1 = {}
    for label, item in counts.items():
        tp, fp, fn = (
            item["true_positive"],
            item["false_positive"],
            item["false_negative"],
        )
        support = tp + fn
        recalls[label] = tp / support if support else None
        precision = tp / (tp + fp) if tp + fp else 0.0
        recall = recalls[label] or 0.0
        class_f1[label] = (
            2 * precision * recall / (precision + recall)
            if precision + recall
            else 0.0
        )
    present = [label for label in CLASSES if recalls[label] is not None]
    macro_f1 = (
        sum(class_f1[label] for label in present) / len(present) if present else 0.0
    )
    return {
        "rows": len(actual_predictions),
        "alert_recall": recalls["ALERT"],
        "macro_f1": macro_f1,
        "recall": recalls,
    }


def _predicted_class_expression():
    expression = F.lit(None).cast("string")
    for index, label in enumerate(CLASSES):
        expression = F.when(F.col("prediction") == index, F.lit(label)).otherwise(
            expression
        )
    return expression


def _fit_model(training: DataFrame):
    """Fit the fixed-order label map, assembler, scaler, and multinomial LR."""
    label_indexer = StringIndexerModel.from_labels(
        list(CLASSES), inputCol="status", outputCol="label"
    )
    indexed = label_indexer.transform(training)
    assembler = VectorAssembler(
        inputCols=list(FEATURE_NAMES),
        outputCol="raw_features",
        handleInvalid="error",
    )
    assembled = assembler.transform(indexed).orderBy("region", "hour").coalesce(1)
    scaler = StandardScaler(
        inputCol="raw_features",
        outputCol="scaled_features",
        withMean=True,
        withStd=True,
    ).fit(assembled)
    scaled = scaler.transform(assembled).orderBy("region", "hour").coalesce(1)

    estimator = (
        LogisticRegression(
            labelCol="label",
            featuresCol="scaled_features",
            family="multinomial",
            standardization=False,
            fitIntercept=True,
            **MODEL_SETTINGS,
        )
        .setPredictionCol("prediction")
        .setProbabilityCol("probability")
    )
    model = estimator.fit(scaled)
    return label_indexer, assembler, scaler, model


def evaluate_model(
    evaluation: DataFrame,
    label_indexer,
    assembler,
    scaler,
    model,
):
    indexed = label_indexer.transform(evaluation)
    predicted = model.transform(scaler.transform(assembler.transform(indexed)))
    rows = predicted.withColumn(
        "predicted_status", _predicted_class_expression()
    ).select("status", "predicted_status").collect()
    return classification_metrics(
        [(row["status"], row["predicted_status"]) for row in rows]
    )


def extract_model_numbers(scaler, model):
    matrix = model.coefficientMatrix.toArray().tolist()
    return {
        "coefficients": [[float(value) for value in row] for row in matrix],
        "intercepts": [float(value) for value in model.interceptVector],
        "scaler_mean": [float(value) for value in scaler.mean],
        "scaler_std": [float(value) for value in scaler.std],
    }


def top_contributions(scaled, class_coefficients, top=3):
    """Spark's top features for one decision, ranked like scoring.explain.

    The parity check compares the two.
    """
    contributions = [
        {"feature": name, "contribution": float(coefficient) * float(value)}
        for name, coefficient, value in zip(FEATURE_NAMES, class_coefficients, scaled)
    ]
    contributions.sort(key=lambda f: -abs(f["contribution"]))
    return contributions[:top]


def parity_rows(history_features, assembler, scaler, model):
    """Score the same fixed first 50 history region-hours on every run."""
    samples = (
        history_features.filter(F.col("source") == "history")
        .orderBy("hour", "region")
        .limit(PARITY_SAMPLE_COUNT)
    )
    if samples.limit(1).count() == 0:
        raise ValueError("no history feature rows are available for parity samples")
    predicted = model.transform(scaler.transform(assembler.transform(samples)))
    rows = predicted.select(
        "region", "hour", "prediction", "probability", "scaled_features"
    ).collect()
    coefficients = model.coefficientMatrix.toArray()
    output = []
    for row in rows:
        probabilities = [float(value) for value in row["probability"]]
        decision_index = int(row["prediction"])
        output.append(
            {
                "region": row["region"],
                "hour": _utc_datetime(row["hour"]),
                "p_low": probabilities[0],
                "p_watch": probabilities[1],
                "p_alert": probabilities[2],
                "decision": CLASSES[decision_index],
                "top_features": top_contributions(
                    row["scaled_features"].toArray(), coefficients[decision_index]
                ),
            }
        )
    return output


def store_candidate(
    settings,
    version_id,
    data_start,
    data_end,
    holdout_start,
    numbers,
    fill_values,
    metrics,
    parity_samples,
):
    details = {
        "rows": metrics["rows"],
        "alert_recall": metrics["alert_recall"],
        "macro_f1": metrics["macro_f1"],
        "recall": metrics["recall"],
        "training_settings": MODEL_SETTINGS,
    }
    connection = psycopg2.connect(**settings)
    try:
        with connection:
            with connection.cursor() as cursor:
                cursor.execute(
                    """
                    INSERT INTO model_versions (
                        version_id, data_window_start, data_window_end, holdout_start,
                        classes, feature_names, coefficients, intercepts, scaler_mean,
                        scaler_std, fill_values, eval_metric, eval_value, eval_details,
                        state
                    )
                    VALUES (
                        %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, 'candidate'
                    )
                    """,
                    (
                        version_id,
                        data_start,
                        data_end,
                        holdout_start,
                        psycopg2.extras.Json(list(CLASSES)),
                        psycopg2.extras.Json(list(FEATURE_NAMES)),
                        psycopg2.extras.Json(numbers["coefficients"]),
                        psycopg2.extras.Json(numbers["intercepts"]),
                        psycopg2.extras.Json(numbers["scaler_mean"]),
                        psycopg2.extras.Json(numbers["scaler_std"]),
                        psycopg2.extras.Json(
                            [fill_values[name] for name in FEATURE_NAMES]
                        ),
                        "alert_recall_then_macro_f1",
                        metrics["macro_f1"],
                        psycopg2.extras.Json(details),
                    ),
                )
                psycopg2.extras.execute_values(
                    cursor,
                    """
                    INSERT INTO parity_samples (
                        version_id, region, hour, p_low, p_watch, p_alert, decision,
                        top_features
                    ) VALUES %s
                    """,
                    [
                        (
                            version_id,
                            row["region"],
                            row["hour"],
                            row["p_low"],
                            row["p_watch"],
                            row["p_alert"],
                            row["decision"],
                            psycopg2.extras.Json(row["top_features"]),
                        )
                        for row in parity_samples
                    ],
                )
    finally:
        connection.close()


def train(spark: SparkSession, settings=None):
    """Fit one candidate model from arrived labels and persist all model numbers."""
    settings = settings or features._postgres_settings()
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    labeled, all_features = load_training_rows(spark, settings)
    training, evaluation, data_start, data_end, holdout_start = split_training_window(
        labeled
    )
    fill_values = calculate_fill_values(training)
    training = fill_missing(training, fill_values)
    evaluation = fill_missing(evaluation, fill_values)

    class_counts = {
        row["status"]
        for row in training.select("status").distinct().collect()
    }
    if set(CLASSES) - class_counts:
        raise ValueError("training window must contain all three outbreak statuses")

    label_indexer, assembler, scaler, model = _fit_model(training)
    metrics = evaluate_model(evaluation, label_indexer, assembler, scaler, model)
    numbers = extract_model_numbers(scaler, model)
    sample_rows = parity_rows(
        fill_missing(all_features, fill_values), assembler, scaler, model
    )
    version_id = f"lr-{uuid.uuid4().hex}"
    store_candidate(
        settings,
        version_id,
        data_start,
        data_end,
        holdout_start,
        numbers,
        fill_values,
        metrics,
        sample_rows,
    )
    print(
        json.dumps(
            {
                "version_id": version_id,
                "state": "candidate",
                "data_window_start": data_start.isoformat(),
                "data_window_end": data_end.isoformat(),
                "holdout_start": holdout_start.isoformat(),
                "feature_names": list(FEATURE_NAMES),
                "evaluation": metrics,
                "parity_samples": len(sample_rows),
            },
            sort_keys=True,
        ),
        flush=True,
    )
    return version_id


def main():
    spark = (
        SparkSession.builder.appName("phase3-train")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    try:
        train(spark)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
