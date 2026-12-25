import contextlib
import io
import json
import sys
import unittest
from types import SimpleNamespace
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'app'))
import route_enrich as r
from confluent_kafka import TopicPartition, KafkaError, KafkaException

with open(ROOT / 'data/sample-raw.jsonl') as f:
    EVENTS = [json.loads(line) for line in f]

class Message:
    def __init__(self, event, offset, partition=0, error=None):
        self.event, self.off, self.part, self.err = event, offset, partition, error
    def value(self): return json.dumps(self.event).encode()
    def key(self): return None
    def offset(self): return self.off
    def partition(self): return self.part
    def error(self): return self.err

class Consumer:
    def __init__(self, messages, bounds, offsets=None, commit_error=False):
        self.messages, self.bounds = list(messages), bounds
        self.offsets = dict(offsets or {})
        self.commits, self.paused = [], []
        self.commit_error = commit_error
    def list_topics(self, *args, **kwargs):
        return SimpleNamespace(topics={r.topics.VALID_TOPIC: SimpleNamespace(error=None, partitions=self.bounds)})
    def committed(self, partitions, **kwargs):
        return [TopicPartition(p.topic, p.partition, self.offsets.get(p.partition, -1001)) for p in partitions]
    def get_watermark_offsets(self, p, **kwargs): return self.bounds[p.partition]
    def assign(self, partitions):
        starts = {p.partition:p.offset for p in partitions}
        self.messages = [m for m in self.messages if m.part in starts and m.off >= starts[m.part]]
    def poll(self, timeout): return self.messages.pop(0) if self.messages else None
    def pause(self, partitions): self.paused.extend(p.partition for p in partitions)
    def commit(self, offsets, asynchronous):
        if self.commit_error: raise RuntimeError('commit failed')
        for p in offsets:
            self.offsets[p.partition] = p.offset
            self.commits.append((p.partition, p.offset))
        return offsets

class Producer:
    def __init__(self, consumer=None, error=None, timeout=False, capacity=None):
        self.records, self.callbacks = [], []
        self.consumer, self.error, self.timeout = consumer, error, timeout
        self.capacity = capacity
        self.flush_sizes = []
    def produce(self, topic, key, value, on_delivery):
        if self.capacity is not None and len(self.callbacks) >= self.capacity:
            raise BufferError('queue full')
        self.records.append((topic, key, json.loads(value)))
        self.callbacks.append(on_delivery)
        self.before_flush = list(self.consumer.commits) if self.consumer else []
    def poll(self, timeout): pass
    def flush(self, timeout):
        self.flush_sizes.append(len(self.callbacks))
        if self.timeout: return len(self.callbacks)
        if self.consumer: assert self.before_flush == self.consumer.commits
        callbacks, self.callbacks = self.callbacks, []
        for callback in callbacks: callback(self.error, None)
        return 0

class Tests(unittest.TestCase):
    def execute(self, c, p=None, **kwargs):
        p = p or Producer(c)
        with contextlib.redirect_stdout(io.StringIO()):
            return r.run(c,p,'test-run', **kwargs), p
    def test_all_samples_and_preserved_fields(self):
        c = Consumer([Message(e,i,i%3) for i,e in enumerate(EVENTS)], {0:(0,298),1:(0,299),2:(0,300)})
        counts,p = self.execute(c)
        self.assertEqual(sum(counts.values()),300)
        self.assertEqual(set(topic for topic,_,_ in p.records),set(r.topics.TYPE_TOPICS.values()))
        self.assertEqual(p.flush_sizes,[300])
        for source,(topic,key,event) in zip(EVENTS,p.records):
            self.assertEqual(key,source['patient_id'].encode())
            self.assertEqual({k:event[k] for k in source},source)
            self.assertEqual(event['pipeline_run'],'test-run')
            self.assertEqual(event['event_id'],r.contract.identity(source))
        self.assertEqual(c.offsets,{0:298,1:299,2:300})
    def test_restart_only_new_records(self):
        c = Consumer([Message(EVENTS[0],i) for i in range(3)],{0:(0,3)}, {0:2})
        counts,_ = self.execute(c)
        self.assertEqual(sum(counts.values()),1)
        counts,_ = self.execute(c)
        self.assertEqual(sum(counts.values()),0)
    def test_new_arrivals_beyond_snapshot_untouched(self):
        c = Consumer([Message(EVENTS[0],i) for i in range(3)],{0:(0,2)})
        counts,_ = self.execute(c)
        self.assertEqual(sum(counts.values()),2)
        self.assertEqual(c.offsets,{0:2})
    def test_delivery_failure_and_timeout_never_commit(self):
        for p in [Producer(error=KafkaError(KafkaError._MSG_TIMED_OUT)),Producer(timeout=True)]:
            c = Consumer([Message(EVENTS[0],0)],{0:(0,1)})
            with self.assertRaises((RuntimeError,KafkaException)): self.execute(c,p)
            self.assertEqual(c.commits,[])
    def test_invalid_handoff_never_commits(self):
        c = Consumer([Message({'event_type':'unknown'},0)],{0:(0,1)})
        with self.assertRaises(ValueError): self.execute(c)
        self.assertEqual(c.commits,[])
    def test_commit_failure_fails_run(self):
        c = Consumer([Message(EVENTS[0],0)],{0:(0,1)},commit_error=True)
        with self.assertRaisesRegex(RuntimeError,'commit failed'): self.execute(c)
    def test_empty_topic(self):
        counts,_ = self.execute(Consumer([],{0:(0,0),1:(0,0)}))
        self.assertEqual(sum(counts.values()),0)
    def test_expired_offset_fails(self):
        with self.assertRaisesRegex(RuntimeError,'outside retained range'):
            self.execute(Consumer([],{0:(5,8)},{0:2}))
    def test_eof_offset_gap(self):
        eof = Message(None,3,error=KafkaError(KafkaError._PARTITION_EOF))
        c = Consumer([Message(EVENTS[0],0),eof],{0:(0,3)})
        counts,_ = self.execute(c)
        self.assertEqual(sum(counts.values()),1)
        self.assertEqual(c.offsets,{0:3})
    def test_stall_fails(self):
        with self.assertRaisesRegex(RuntimeError,'timed out'):
            self.execute(Consumer([],{0:(0,1)}),idle_timeout=0)

    def test_500_batches_and_final_partial(self):
        c = Consumer([Message(EVENTS[0],i) for i in range(1201)],{0:(0,1201)})
        counts,p = self.execute(c)
        self.assertEqual(p.flush_sizes,[500,500,201])
        self.assertEqual(c.commits,[(0,500),(0,1000),(0,1201)])
        self.assertEqual(sum(counts.values()),1201)
    def test_delivery_failure_preserves_previous_batch(self):
        c = Consumer([Message(EVENTS[0],i) for i in range(501)],{0:(0,501)})
        p = Producer(c)
        original_flush = p.flush
        def flush(timeout):
            if p.flush_sizes: p.error = KafkaError(KafkaError._MSG_TIMED_OUT)
            return original_flush(timeout)
        p.flush = flush
        with self.assertRaises(KafkaException): self.execute(c,p)
        self.assertEqual(c.offsets,{0:500})
    def test_full_queue_drains_then_retries(self):
        c = Consumer([Message(EVENTS[0],i) for i in range(501)],{0:(0,501)})
        counts,p = self.execute(c,Producer(c,capacity=200))
        self.assertEqual(p.flush_sizes,[200,200,101])
        self.assertEqual(sum(counts.values()),501)
        self.assertEqual(c.offsets,{0:501})
    def test_partition_commit_error(self):
        c = Consumer([Message(EVENTS[0],0)],{0:(0,1)})
        c.commit = lambda **kwargs: [SimpleNamespace(error=KafkaError(KafkaError._FAIL))]
        with self.assertRaises(KafkaException): self.execute(c)

if __name__ == '__main__': unittest.main()
