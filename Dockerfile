# One image with everything the demo runs: the Python services and Spark.
# On the cluster these were two images (app/Containerfile and spark/Containerfile).
FROM docker.io/library/python:3.11-slim-bookworm
RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /engine
COPY requirements.txt requirements-test.txt ./
RUN pip install --no-cache-dir -r requirements-test.txt
# Download Spark's Kafka and PostgreSQL connectors now, so the demo starts fast.
RUN echo "print('connectors ready')" > /tmp/fetch.py \
    && spark-submit --conf spark.jars.ivy=/tmp/ivy --packages \
       org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3,org.postgresql:postgresql:42.7.4 \
       /tmp/fetch.py \
    && cp /tmp/ivy/jars/*.jar "$(python -c 'import pyspark, os; print(os.path.dirname(pyspark.__file__))')/jars/" \
    && rm -rf /tmp/ivy /tmp/fetch.py
COPY . .
ENV TZ=UTC PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1 \
    PYTHONPATH=/engine/app:/engine/spark/app \
    PYSPARK_PYTHON=python3.11 PYSPARK_DRIVER_PYTHON=python3.11
CMD ["python", "demo/run_demo.py"]
