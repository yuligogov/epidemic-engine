"""PostgreSQL connection for the Python parts of the Engine.

Settings come from the ``postgres-credentials`` Secret (POSTGRES_USER,
POSTGRES_PASSWORD, POSTGRES_DB) and the Service ``postgres:5432``. Pods that
use this must set ``enableServiceLinks: false``, or Kubernetes overwrites
POSTGRES_PORT with ``tcp://<ip>:5432``.
"""

import os

import psycopg2
import psycopg2.extras


def connect():
    """Open a connection whose cursors return rows as dicts."""
    return psycopg2.connect(
        host=os.environ.get("POSTGRES_HOST", "postgres"),
        port=int(os.environ.get("POSTGRES_PORT", "5432")),
        dbname=os.environ["POSTGRES_DB"],
        user=os.environ["POSTGRES_USER"],
        password=os.environ["POSTGRES_PASSWORD"],
        cursor_factory=psycopg2.extras.RealDictCursor,
    )


def active_model_row(cur):
    """Return the active ``model_versions`` row, or None if none is active."""
    cur.execute(
        """
        SELECT m.*
        FROM active_model a
        JOIN model_versions m ON m.version_id = a.version_id
        """
    )
    return cur.fetchone()
