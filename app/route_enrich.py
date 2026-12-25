"""Route one bounded batch from the valid topic; run only one instance per group.

Resume from committed offsets, flush outputs and commit every 500 events.
Routed records are keyed by patient_id, even when the incoming key is null.
A crash between delivery and commit may duplicate output (at-least-once).
"""

import argparse
import json
import os
import sys
import time
from collections import Counter

from confluent_kafka import Consumer, KafkaError, KafkaException, Producer, TopicPartition

import contract
import kafka_config
import topics


class OutputBatch:
    """Commit input offsets only after every queued output is acknowledged."""

    def __init__(self, consumer, producer, run_name, size=500):
        if size < 1:
            raise ValueError('batch size must be positive')
        self.consumer = consumer
        self.producer = producer
        self.run_name = run_name
        self.size = size
        self.offsets = {}
        self.queued = 0
        self.deliveries = []

    def publish(self, message):
        event = json.loads(message.value())
        enriched = contract.enrich(event, self.run_name)
        destination = topics.TYPE_TOPICS[event['event_type']]
        value = json.dumps(enriched, ensure_ascii=False, allow_nan=False).encode('utf-8')
        while True:
            try:
                self.producer.produce(
                    destination,
                    key=event['patient_id'].encode('utf-8'),
                    value=value,
                    on_delivery=lambda error, _message: self.deliveries.append(error),
                )
                break
            except BufferError:
                # Drain a full producer queue before retrying this unsent record.
                if not self.queued:
                    raise
                self.flush()
        self.queued += 1
        self.offsets[message.partition()] = message.offset() + 1
        self.producer.poll(0)
        if self.queued >= self.size:
            self.flush()
        return destination

    def flush(self):
        if not self.offsets:
            return
        remaining = self.producer.flush(30)
        if remaining or len(self.deliveries) != self.queued:
            raise RuntimeError('output delivery timed out; batch offsets were not committed')
        for error in self.deliveries:
            if error is not None:
                raise KafkaException(error)
        results = self.consumer.commit(
            offsets=[TopicPartition(topics.VALID_TOPIC, partition, offset)
                     for partition, offset in sorted(self.offsets.items())],
            asynchronous=False,
        )
        for result in results:
            if result.error is not None:
                raise KafkaException(result.error)
        self.offsets.clear()
        self.deliveries.clear()
        self.queued = 0


def run(consumer, producer, run_name, idle_timeout=60, batch_size=500):
    """Process the start-of-run snapshot, returning counts by output topic.

    Explicit assignment covers every partition. This is a single-worker batch
    job, not a horizontally scaled subscription: do not overlap runs using the
    same group. New partitions and later arrivals are handled by the next run.
    """
    metadata = consumer.list_topics(topics.VALID_TOPIC, timeout=20)
    info = metadata.topics.get(topics.VALID_TOPIC)
    if info is None or info.error is not None or not info.partitions:
        raise RuntimeError(f'valid topic is unavailable: {topics.VALID_TOPIC}')
    partitions = [TopicPartition(topics.VALID_TOPIC, p) for p in sorted(info.partitions)]
    saved = consumer.committed(partitions, timeout=20)
    assignments, ends = [], {}
    for partition in saved:
        if partition.error is not None:
            raise KafkaException(partition.error)
        low, high = consumer.get_watermark_offsets(partition, timeout=20, cached=False)
        start = low if partition.offset < 0 else partition.offset
        if not low <= start <= high:
            raise RuntimeError(
                f'partition {partition.partition}: committed offset {start} is outside '
                f'retained range [{low}, {high}]; investigate retention or topic recreation'
            )
        print(json.dumps({'partition': partition.partition, 'start': start, 'end': high}), flush=True)
        if start < high:
            assignments.append(TopicPartition(topics.VALID_TOPIC, partition.partition, start))
            ends[partition.partition] = high
    counts = Counter({topic: 0 for topic in topics.TYPE_TOPICS.values()})
    if not assignments:
        return dict(counts)
    consumer.assign(assignments)
    batch = OutputBatch(consumer, producer, run_name, batch_size)
    last_progress = time.monotonic()
    while ends:
        message = consumer.poll(1)
        if message is None:
            if time.monotonic() - last_progress >= idle_timeout:
                raise RuntimeError('timed out waiting for the remaining snapshot records')
            continue
        partition = message.partition()
        error = message.error()
        if error is not None and error.code() != KafkaError._PARTITION_EOF:
            raise KafkaException(error)
        if partition not in ends:
            continue
        end = ends[partition]
        if error is not None and message.offset() < end:
            raise RuntimeError('partition ended before its captured high watermark')
        if error is None and message.offset() < end:
            destination = batch.publish(message)
            counts[destination] += 1
        if message.offset() >= end or (error is None and message.offset() + 1 >= end):
            # Also advance across offset gaps, but never consume beyond the snapshot.
            batch.offsets[partition] = end
            consumer.pause([TopicPartition(topics.VALID_TOPIC, partition)])
            del ends[partition]
        last_progress = time.monotonic()
    batch.flush()
    return dict(counts)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--run-name', default=os.environ.get('PIPELINE_RUN'))
    parser.add_argument('--group-id', default=f'{topics.TEAM}-route-enrich')
    args = parser.parse_args()
    if not args.run_name or not args.run_name.strip():
        parser.error('--run-name or PIPELINE_RUN must be non-empty')
    if not args.group_id.strip():
        parser.error('--group-id must be non-empty')
    consumer = Consumer({
        **kafka_config.connection(),
        'group.id': args.group_id,
        'enable.auto.commit': False,
        'enable.auto.offset.store': False,
        'enable.partition.eof': True,
        'allow.auto.create.topics': False,
        'auto.offset.reset': 'error',
    })
    try:
        producer = Producer({
            **kafka_config.connection(),
            'enable.idempotence': True,
            'acks': 'all',
            'message.timeout.ms': 30000,
        })
        counts = run(consumer, producer, args.run_name)
        print(json.dumps({'pipeline_run': args.run_name, 'group': args.group_id,
                          'routed': counts, 'total': sum(counts.values())}), flush=True)
    finally:
        consumer.close()


if __name__ == '__main__':
    try:
        main()
    except Exception as exc:
        print(f'route-and-enrich failed: {exc}', file=sys.stderr, flush=True)
        sys.exit(1)
