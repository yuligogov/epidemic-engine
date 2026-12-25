"""Create the team's topics with their partitions and retention.

Every topic gets ``retention.bytes=-1`` (no size limit) and the
``retention.ms`` listed in ``topics.py``.

Safe to run more than once. A missing topic is created; an existing one has
its retention set again, so the broker always matches ``topics.py``. Then it
prints each topic's partition count and retention as the broker reports them.

Usage, from the repository root:
    python3 app/create_topics.py           # course cluster
    python3 app/create_topics.py --local   # also create the raw topic

The raw topic already exists on the course cluster. ``--local`` also creates
it, for testing against a Kafka on your laptop.

Exit status:
    0 if every topic exists with its retention; 1 otherwise.
"""

import sys

from confluent_kafka import KafkaError
from confluent_kafka.admin import (
    AdminClient,
    AlterConfigOpType,
    ConfigEntry,
    ConfigResource,
    NewTopic,
    ResourceType,
)

import kafka_config
import topics


def wanted_topics(local):
    """Return ``{topic: retention.ms}`` for the topics this run manages."""
    wanted = dict(topics.CREATED_TOPICS)
    if local:
        wanted[topics.RAW_TOPIC] = topics.KEEP_FOREVER
    return wanted


def create_missing(admin, wanted):
    """Create each topic that does not exist yet.

    Returns:
        The names of topics that already existed, and the number of failures.
    """
    new_topics = [
        NewTopic(
            topic,
            num_partitions=topics.PARTITIONS,
            replication_factor=-1,  # the broker's default
            config={"retention.ms": retention, "retention.bytes": topics.NO_SIZE_LIMIT},
        )
        for topic, retention in wanted.items()
    ]
    existing, failures = [], 0
    for topic, future in admin.create_topics(new_topics).items():
        try:
            future.result()
            print(f"created  {topic}")
        except Exception as e:
            err = e.args[0] if e.args else None
            if isinstance(err, KafkaError) and err.code() == KafkaError.TOPIC_ALREADY_EXISTS:
                print(f"exists   {topic}")
                existing.append(topic)
            else:
                print(f"FAILED   {topic}: {e}")
                failures += 1
    return existing, failures


def set_retention(admin, wanted, names):
    """Set retention.ms and retention.bytes on existing topics. Returns the number of failures."""
    if not names:
        return 0
    resources = [
        ConfigResource(
            ResourceType.TOPIC,
            topic,
            incremental_configs=[
                ConfigEntry(name, value, incremental_operation=AlterConfigOpType.SET)
                for name, value in (
                    ("retention.ms", wanted[topic]),
                    ("retention.bytes", topics.NO_SIZE_LIMIT),
                )
            ],
        )
        for topic in names
    ]
    failures = 0
    for resource, future in admin.incremental_alter_configs(resources).items():
        try:
            future.result()
        except Exception as e:
            print(f"FAILED   retention for {resource.name}: {e}")
            failures += 1
    return failures


def report(admin, wanted):
    """Print what the broker has. Returns the number of mismatches."""
    metadata = admin.list_topics(timeout=20)
    resources = [ConfigResource(ResourceType.TOPIC, topic) for topic in wanted]
    configs = admin.describe_configs(resources)

    mismatches = 0
    for resource, future in configs.items():
        topic = resource.name
        info = metadata.topics.get(topic)
        partitions = len(info.partitions) if info else 0
        try:
            config = future.result()
            retention = config["retention.ms"].value
            size_limit = config["retention.bytes"].value
        except Exception as e:
            retention = size_limit = f"unknown ({e})"
        ok = (
            partitions == topics.PARTITIONS
            and retention == wanted[topic]
            and size_limit == topics.NO_SIZE_LIMIT
        )
        mismatches += not ok
        mark = "ok" if ok else "MISMATCH"
        print(
            f"broker   {topic}: partitions={partitions} "
            f"retention.ms={retention} retention.bytes={size_limit} {mark}"
        )
    return mismatches


def main():
    local = "--local" in sys.argv[1:]
    wanted = wanted_topics(local)
    admin = AdminClient(kafka_config.connection())

    existing, failures = create_missing(admin, wanted)
    failures += set_retention(admin, wanted, existing)
    failures += report(admin, wanted)
    sys.exit(1 if failures else 0)


if __name__ == "__main__":
    main()
