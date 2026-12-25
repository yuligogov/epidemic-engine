"""Phase 2 Spark job: compute the analytics and write them to both stores."""

import os

from pyspark.sql import SparkSession

from analytics import read_and_compute
from store_writer import write_results


def main():
    spark = (
        SparkSession.builder.appName("phase2-analytics")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    try:
        bootstrap = os.environ.get(
            "KAFKA_BOOTSTRAP_SERVERS", "kafka-team02-kafka-bootstrap:9092"
        )
        results = read_and_compute(spark, bootstrap)
        write_results(results)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
