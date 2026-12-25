"""Exercise a real dump/RDB, source data loss, restore, and corrupt-backup refusal."""
import json
import os
from pathlib import Path
import tempfile
from unittest.mock import patch
import psycopg2
from store_backup import ROOT, backup, local_stores, pg_results, redis_results, validate, verify

with tempfile.TemporaryDirectory() as directory, local_stores(password="local-test") as (port, client):
    os.environ.update(POSTGRES_HOST='127.0.0.1', POSTGRES_PORT=str(port),
                      POSTGRES_USER='postgres', POSTGRES_PASSWORD='', POSTGRES_DB='restore_check',
                      REDIS_HOST='127.0.0.1', REDIS_PORT='56379', REDIS_PASSWORD='local-test', KEEP_BACKUPS='2')
    with psycopg2.connect(host='127.0.0.1', port=port, user='postgres', dbname='restore_check') as conn:
        with conn.cursor() as cur:
            cur.execute((ROOT / 'schema.sql').read_text())
            cur.execute("INSERT INTO region_severity_hourly VALUES ('Boston', '2026-12-12 00:00Z', 2, 10, 0.2)")
    client.hset('region:Boston', mapping={'min_beds': '7', 'hour': '2026-12-12T00:00:00Z'})
    client.zadd('bed_pressure', {'Boston': 7})
    first = backup(directory)
    second = backup(directory)
    saved = backup(directory)
    assert not first.exists() and second.exists() and saved.exists(), 'retention failed'
    expected = validate(saved)
    with patch('store_backup.run', side_effect=RuntimeError('simulated dump failure')):
        try:
            backup(directory)
        except RuntimeError:
            pass
        else:
            raise AssertionError('Failed dump was accepted')
    assert saved.exists() and second.exists(), 'Failed backup removed good snapshots'
    assert not list(Path(directory).glob('.partial-*')), 'Failed snapshot was not cleaned up'
    print('Failed backup preserved both completed sets and cleaned its partial directory.', flush=True)
    with psycopg2.connect(host='127.0.0.1', port=port, user='postgres', dbname='restore_check') as conn:
        with conn.cursor() as cur:
            cur.execute('TRUNCATE region_severity_hourly')
        assert pg_results(conn) != expected['postgres']
    client.flushdb()
    assert redis_results(client) != expected['redis']
    print('Injected data loss in disposable source stores; both query results changed.', flush=True)
    verify(saved)
    dump = saved / 'postgres.dump'
    dump.write_bytes(dump.read_bytes() + b'corruption')
    try:
        verify(saved)
    except ValueError as exc:
        assert 'checksum' in str(exc)
        print('Corrupted backup rejected before restore.', flush=True)
    else:
        raise AssertionError('Corrupted backup was accepted')
    verify(second)
    print('PASS: data-loss recovery, query equality, retention, and recovery using previous valid backup.', flush=True)
