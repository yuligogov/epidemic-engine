"""Scheduled snapshots and isolated restore verification; never restore over live stores."""
import argparse
from contextlib import contextmanager
from datetime import datetime, timezone
import fcntl
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import time
import uuid

import psycopg2
import redis

ROOT = Path(__file__).resolve().parent


def run(args, **kwargs):
    return subprocess.run(args, check=True, **kwargs)


def encode(value):
    return json.dumps(value, sort_keys=True, default=str, indent=2) + '\n'


def digest(path):
    h = hashlib.sha256()
    with open(path, 'rb') as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b''):
            h.update(block)
    return h.hexdigest()


def pg_results(conn):
    with conn.cursor() as cur:
        cur.execute((ROOT / 'postgres_severity.sql').read_text())
        severity = cur.fetchall()
        counts = {}
        for table in ('region_severity_hourly', 'event_counts_hourly',
                      'bed_pressure_hourly', 'features_hourly', 'decisions',
                      'model_versions', 'outbreak_status'):
            cur.execute('SELECT count(*) FROM ' + table)  # fixed allowlist
            counts[table] = cur.fetchone()[0]
    return json.loads(encode({'severity': severity, 'counts': counts}))


def redis_results(client):
    # One atomic read of the ranking and region hashes, matching the analytic.
    return json.loads(client.eval('''
local result = {ranking = redis.call('ZRANGE', 'bed_pressure', 0, -1, 'WITHSCORES'), regions = {}}
for _, key in ipairs(redis.call('KEYS', 'region:*')) do
    local fields = redis.call('HGETALL', key)
    local values = {}
    for i=1,#fields,2 do values[fields[i]] = fields[i+1] end
    result.regions[key] = values
end
return cjson.encode(result)
''', 0))


def backup(destination):
    destination = Path(destination)
    destination.mkdir(parents=True, exist_ok=True)
    keep = int(os.environ.get('KEEP_BACKUPS', '2'))
    if keep < 1:
        raise ValueError('KEEP_BACKUPS must be positive')
    # Also protects against an operator accidentally overlapping a manual run.
    with (destination / '.lock').open('w') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        name = datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S%fZ-') + uuid.uuid4().hex[:8]
        pending = destination / ('.partial-' + name)
        pending.mkdir(mode=0o700)
        started = time.monotonic()
        try:
            settings = dict(host=os.environ.get('POSTGRES_HOST', 'postgres'),
                            port=os.environ.get('POSTGRES_PORT', '5432'),
                            user=os.environ['POSTGRES_USER'],
                            password=os.environ['POSTGRES_PASSWORD'],
                            dbname=os.environ['POSTGRES_DB'], connect_timeout=15)
            env = dict(os.environ, PGHOST=settings['host'], PGPORT=settings['port'],
                       PGUSER=settings['user'], PGPASSWORD=settings['password'],
                       PGDATABASE=settings['dbname'])
            with psycopg2.connect(**settings) as conn:
                conn.set_session(isolation_level='REPEATABLE READ', readonly=True)
                with conn.cursor() as cur:
                    cur.execute('SELECT pg_export_snapshot()')
                    snapshot = cur.fetchone()[0]
                expected_pg = pg_results(conn)
                run(['pg_dump', '-Fc', '--no-owner', '--no-acl', '--snapshot=' + snapshot,
                     '-f', str(pending / 'postgres.dump')], env=env, timeout=1200)
            run(['pg_restore', '--list', str(pending / 'postgres.dump')],
                stdout=subprocess.DEVNULL, timeout=60)
            host = os.environ.get('REDIS_HOST', 'redis')
            port = int(os.environ.get('REDIS_PORT', '6379'))
            password = os.environ['REDIS_PASSWORD']
            client = redis.Redis(host=host, port=port, password=password or None,
                                 decode_responses=True, socket_timeout=30)
            before = redis_results(client)
            redis_env = dict(os.environ)
            redis_env.pop('REDISCLI_AUTH', None)
            if password:
                redis_env['REDISCLI_AUTH'] = password
            run(['redis-cli', '-h', host, '-p', str(port), '--rdb', str(pending / 'redis.rdb')],
                env=redis_env, timeout=600)
            after = redis_results(client)
            if before != after:
                raise RuntimeError('Redis analytic changed during snapshot; retry on the next scheduled run')
            run(['redis-check-rdb', str(pending / 'redis.rdb')], timeout=60)
            (pending / 'expected.json').write_text(encode({'postgres': expected_pg, 'redis': before}))
            manifest = {'created_at': datetime.now(timezone.utc).isoformat(),
                        'backup_seconds': round(time.monotonic() - started, 3),
                        'files': {file: digest(pending / file) for file in
                                  ('postgres.dump', 'redis.rdb', 'expected.json')}}
            (pending / 'manifest.json').write_text(encode(manifest))
            final = destination / name
            pending.rename(final)  # only complete sets become selectable
            complete = sorted(p for p in destination.iterdir()
                              if not p.name.startswith('.') and (p / 'manifest.json').is_file())
            for old in complete[:-keep]:
                shutil.rmtree(old)
            print(encode({'event': 'backup_complete', 'backup': name, **manifest}), flush=True)
            return final
        finally:
            if pending.exists():
                shutil.rmtree(pending)


def validate(path):
    path = Path(path)
    manifest = json.loads((path / 'manifest.json').read_text())
    for name in ('postgres.dump', 'redis.rdb', 'expected.json'):
        if digest(path / name) != manifest['files'][name]:
            raise ValueError('Backup checksum mismatch: ' + name)
    return json.loads((path / 'expected.json').read_text())


@contextmanager
def local_stores(pg_port=55432, redis_port=56379, rdb=None, password=None):
    """Disposable services on loopback only, with no production credentials."""
    with tempfile.TemporaryDirectory(prefix='restore-', dir='/tmp') as temp:
        base = Path(temp)
        base.chmod(0o755)
        pg = base / 'pg'
        pg.mkdir()
        shutil.chown(pg, user='postgres', group='postgres')
        rd = base / 'redis'
        rd.mkdir()
        if rdb:
            shutil.copyfile(rdb, rd / 'dump.rdb')
        run(['gosu', 'postgres', 'initdb', '-D', str(pg), '-A', 'trust'], stdout=subprocess.DEVNULL)
        running = False
        proc = None
        try:
            run(['gosu', 'postgres', 'pg_ctl', '-D', str(pg), '-l', str(pg / 'server.log'),
                 '-o', f'-h 127.0.0.1 -p {pg_port} -k {pg}', '-w', 'start'], stdout=subprocess.DEVNULL)
            running = True
            proc = subprocess.Popen(['redis-server', '--bind', '127.0.0.1', '--port', str(redis_port),
                                     '--dir', str(rd), '--appendonly', 'no', '--save', '']
                                    + (['--requirepass', password] if password else []),
                                    stdout=subprocess.DEVNULL)
            client = redis.Redis(host='127.0.0.1', port=redis_port, password=password, decode_responses=True)
            for attempt in range(100):
                try:
                    if client.ping():
                        break
                except redis.ConnectionError:
                    time.sleep(.1)
            else:
                raise RuntimeError('Local Redis did not start')
            run(['createdb', '-h', '127.0.0.1', '-p', str(pg_port), '-U', 'postgres', 'restore_check'])
            yield pg_port, client
        finally:
            if proc:
                proc.terminate()
                proc.wait(timeout=20)
            if running:
                run(['gosu', 'postgres', 'pg_ctl', '-D', str(pg), '-m', 'immediate', '-w', 'stop'],
                    stdout=subprocess.DEVNULL)


def verify(path):
    path = Path(path)
    expected = validate(path)  # reject corruption before starting a restore
    started = time.monotonic()
    with local_stores(pg_port=55433, redis_port=56380, rdb=path / 'redis.rdb') as (port, client):
        run(['pg_restore', '--exit-on-error', '--no-owner', '--no-acl',
             '-h', '127.0.0.1', '-p', str(port), '-U', 'postgres',
             '-d', 'restore_check', str(path / 'postgres.dump')], timeout=1200)
        with psycopg2.connect(host='127.0.0.1', port=port, user='postgres', dbname='restore_check') as conn:
            actual = {'postgres': pg_results(conn), 'redis': redis_results(client)}
        if actual != expected:
            raise ValueError('Restored query results differ from saved source results')
        report = {'event': 'restore_verified', 'backup': path.name,
                  'restore_seconds': round(time.monotonic() - started, 3),
                  'query_results': actual}
        print(encode(report), flush=True)
        return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('action', choices=['backup', 'verify'])
    parser.add_argument('path', help='backup root, or exact completed backup directory for verify')
    args = parser.parse_args()
    (backup if args.action == 'backup' else verify)(args.path)


if __name__ == '__main__':
    main()
