"""Validate the raw events that arrived since the last run.

Valid events go unchanged to the valid topic. Invalid events go to the
quarantine topic with the reasons and the original event. Offsets are
committed only after the outputs are delivered.
"""

import argparse
import json
import sys
import time

from confluent_kafka import Consumer, KafkaError, KafkaException, Producer, TopicPartition

import contract
import kafka_config
import topics


def classify(value, partition, offset):
    """Return (topic, payload) for one raw message value."""
    try:
        event = json.loads(value)
    except (TypeError, ValueError):
        event = None if value is None else value.decode("utf-8", errors="replace")
        reasons = ["value is not valid JSON"]
    else:
        reasons = contract.validate(event)
        if not reasons:
            return topics.VALID_TOPIC, value

    record = contract.quarantine_record(event, reasons, topics.RAW_TOPIC, partition, offset)
    return topics.QUARANTINE_TOPIC, json.dumps(record).encode("utf-8")


def end_offsets(consumer):
    """Return where each partition starts and ends for this run."""
    metadata = consumer.list_topics(topics.RAW_TOPIC, timeout=20)
    topic = metadata.topics.get(topics.RAW_TOPIC)
    if topic is None or not topic.partitions:
        raise RuntimeError(f"raw topic not found: {topics.RAW_TOPIC}")
    partitions = [TopicPartition(topics.RAW_TOPIC, p) for p in topic.partitions]

    starts, ends = {}, {}
    for tp in consumer.committed(partitions, timeout=20):
        low, high = consumer.get_watermark_offsets(tp, timeout=20, cached=False)
        start = tp.offset if tp.offset >= 0 else low
        if start < high:
            starts[tp.partition] = start
            ends[tp.partition] = high
    return starts, ends


def run(consumer, producer, batch_size=500, idle_timeout=60):
    """Validate every event up to the end offsets seen at start-up."""
    counts = {topics.VALID_TOPIC: 0, topics.QUARANTINE_TOPIC: 0}
    starts, ends = end_offsets(consumer)
    print(json.dumps({"start": starts, "end": ends}), flush=True)
    if not ends:
        return counts

    failures = []
    to_commit = {}

    def on_delivery(error, _message):
        if error is not None:
            failures.append(error)

    def flush_and_commit():
        if producer.flush(60) or failures:
            raise RuntimeError(f"delivery failed, offsets not committed: {failures}")
        if to_commit:
            offsets = [TopicPartition(topics.RAW_TOPIC, p, o) for p, o in to_commit.items()]
            for result in consumer.commit(offsets=offsets, asynchronous=False):
                if result.error is not None:
                    raise KafkaException(result.error)
            to_commit.clear()

    consumer.assign([TopicPartition(topics.RAW_TOPIC, p, o) for p, o in starts.items()])
    since_commit = 0
    last_message = time.monotonic()

    while ends:
        message = consumer.poll(1)
        if message is None:
            if time.monotonic() - last_message > idle_timeout:
                raise RuntimeError("timed out before reaching the end offsets")
            continue
        last_message = time.monotonic()

        partition, offset = message.partition(), message.offset()
        if partition not in ends:
            continue

        error = message.error()
        if error is not None and error.code() != KafkaError._PARTITION_EOF:
            raise KafkaException(error)

        if error is None and offset < ends[partition]:
            topic, payload = classify(message.value(), partition, offset)
            producer.produce(topic, key=message.key(), value=payload, on_delivery=on_delivery)
            producer.poll(0)
            counts[topic] += 1
            to_commit[partition] = offset + 1
            since_commit += 1

        if error is not None or offset + 1 >= ends[partition]:
            to_commit[partition] = ends.pop(partition)
            consumer.pause([TopicPartition(topics.RAW_TOPIC, partition)])

        if since_commit >= batch_size:
            flush_and_commit()
            since_commit = 0

    flush_and_commit()
    return counts


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--group-id", default=f"{topics.TEAM}-validate")
    parser.add_argument("--batch-size", type=int, default=500)
    args = parser.parse_args()

    consumer = Consumer({
        **kafka_config.connection(),
        "group.id": args.group_id,
        "enable.auto.commit": False,
        "enable.partition.eof": True,
    })
    producer = Producer({
        **kafka_config.connection(),
        "enable.idempotence": True,
        "acks": "all",
    })
    try:
        counts = run(consumer, producer, args.batch_size)
        print(json.dumps({"group": args.group_id, "counts": counts}), flush=True)
    finally:
        consumer.close()


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        print(f"validate failed: {exc}", file=sys.stderr, flush=True)
        sys.exit(1)
