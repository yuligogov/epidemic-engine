"""Connection settings for the team's Kafka, read from the environment.

Pass the result to Producer, Consumer, or AdminClient. Add any other setting
your program needs to the dictionary it returns.

On the course cluster the team's Kafka has no password and is reachable only
from pods in the team's namespace, so the default needs no environment at all.
For a Kafka in a Podman container on your laptop, set
``KAFKA_BOOTSTRAP_SERVERS=localhost:9092``.

Environment:
    KAFKA_BOOTSTRAP_SERVERS: Broker address (default
        ``kafka-<TEAM>-kafka-bootstrap:9092``).
"""

import os

from topics import TEAM


def connection():
    """Return the base client config for the team's Kafka."""
    return {
        "bootstrap.servers": os.environ.get(
            "KAFKA_BOOTSTRAP_SERVERS", f"kafka-{TEAM}-kafka-bootstrap:9092"
        ),
    }
