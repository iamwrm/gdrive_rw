#!/usr/bin/env python3
"""Linux A/B test. Uses an isolated mount, two checkouts and one disposable Drive folder."""
import argparse
from collections import Counter
from contextlib import contextmanager
import hashlib
import json
import math
import os
from pathlib import Path
import statistics
import subprocess as sp
import tempfile
import time
from urllib import parse, request
import uuid

clock = time.perf_counter


def stats(ms):
    return {'n': len(ms), 'median_ms': round(statistics.median(ms), 3),
            'p95_ms': round(sorted(ms)[math.ceil(.95 * len(ms)) - 1], 3)}


def measure(n, fn):
    samples = []
    for i in range(n):
        start = clock()
        fn(i)
        samples.append((clock() - start) * 1000)
    return stats(samples)


def resources(proc):
    base = Path('/proc') / str(proc.pid)
    usage = (base / 'stat').read_text().split()
    status = dict(line.split(':', 1) for line in (base / 'status').read_text().splitlines())
    io = dict(line.split(':', 1) for line in (base / 'io').read_text().splitlines())
    return {'cpu_ms': (int(usage[13]) + int(usage[14])) * 1000 / os.sysconf('SC_CLK_TCK'),
            'rss_kib': int(status['VmRSS'].split()[0]), 'peak_kib': int(status['VmHWM'].split()[0]),
            'write_bytes': int(io['write_bytes']), 'read_bytes': int(io['read_bytes'])}


def run(binary, home, folder, api, workspace_only):
    auth = home / '.drivepair'
    auth.mkdir(mode=0o700)
    (auth / 'auth.json').symlink_to(Path.home() / '.drivepair/auth.json')
    env = dict(os.environ, HOME=str(home))
    log = home / 'events'
    offset = 0
    output = {}
    previous = {}

    def report(name, proc=None, **values):
        nonlocal offset, previous
        with log.open() as f:
            f.seek(offset)
            records = [line.split() for line in f if line.startswith('API ')]
            offset = f.tell()
        values['calls'] = dict(Counter(r[1] for r in records))
        values['non_2xx'] = sum(not r[2].startswith('2') for r in records)
        values['tx_body'] = sum(int(r[4]) for r in records)
        values['rx_body'] = sum(int(r[5]) for r in records)
        values['api_ms'] = {k: stats([int(r[3])/1000 for r in records if r[1] == k]) for k in values['calls']}
        if proc:
            current = resources(proc)
            values['proc'] = {k: v - previous.get(k, 0) if k not in ('rss_kib', 'peak_kib') else v
                              for k, v in current.items()}
            previous = current
        output[name] = values
        print(name, json.dumps(values), flush=True)

    @contextmanager
    def daemon(*args):
        nonlocal previous
        previous = {}
        with log.open('a') as f:
            proc = sp.Popen([binary, *args], env=env, stderr=f, stdout=f)
            try:
                yield proc
            finally:
                proc.terminate()
                proc.wait(timeout=30)

    def once(*args):
        with log.open('a') as f:
            sp.run([binary, 'workspace', *args], env=env, stderr=f, stdout=f, check=True, timeout=180)

    def wait(proc, test, limit=120):
        end = clock() + limit
        while not test():
            if proc.poll() is not None or clock() > end:
                raise RuntimeError('worker stopped or timed out: ' + log.read_text()[-500:])
            time.sleep(.025)

    names = [f'unit{i:02}.py' for i in range(12)]
    once('checkout', 'seed', folder)
    for name in names:
        (home / 'DriveWork/seed' / name).write_bytes(b'#' * 4096)
    once('push', 'seed')
    report('seed')

    def tree(root):
        for name in names:
            assert len((root / name).read_bytes()) == 4096

    def saves(root, first):
        # Hold one descriptor for ten overwrite + fsync operations. Reopening
        # between revisions also triggers a separate stale-version read path.
        with (root / names[0]).open('r+b', buffering=0) as f:
            def save(i):
                f.seek(0)
                assert f.write(bytes([first+i]) * 4096) == 4096
                os.fsync(f.fileno())
            return measure(10, save)

    if not workspace_only:
        # Drive asynchronously changes versions during post-upload indexing. Let
        # that settle before the reference client's strict version check on read.
        time.sleep(25)
        mount = home / 'mnt'
        mount.mkdir()

        with daemon('mount', '--folder', folder, '--ttl', '60s', '--write-mib', '256', str(mount)) as proc:
            wait(proc, mount.is_mount)
            assert sorted(os.listdir(mount)) == names
            report('mount_setup', proc)
            report('fuse_cold_tree', proc, **measure(1, lambda _: tree(mount)))
            report('fuse_warm_tree', proc, **measure(20, lambda _: tree(mount)))
            start = clock()
            save_times = saves(mount, 0)
            report('fuse_10_saves', proc, **save_times, foreground_s=round(clock()-start, 4))
    start = clock()
    once('checkout', 'local', folder)
    report('checkout', elapsed_s=round(clock()-start, 3))
    root = home / 'DriveWork/local'
    expected = b'#' if workspace_only else bytes([9])
    assert (root / names[0]).read_bytes() == expected * 4096
    index = auth / 'workspaces/local/index.json'

    def uploaded(name, md5):
        return json.loads(index.read_text()).get(name, {}).get('Remote', {}).get('MD5Checksum') == md5

    with daemon('workspace', 'watch', 'local') as proc:
        time.sleep(.25)
        report('worker_setup', proc)
        report('local_tree', proc, **measure(20, lambda _: tree(root)))
        start = clock()
        times = saves(root, 10)
        foreground = clock()-start
        wait(proc, lambda: uploaded(names[0], hashlib.md5(bytes([19])*4096).hexdigest()))
        report('local_10_saves', proc, **times, foreground_s=round(foreground, 4), cloud_s=round(clock()-start, 3))
        payload = os.urandom(1024*1024)
        h = hashlib.md5()
        for _ in range(64):
            h.update(payload)
        start = clock()
        with (root / 'large.bin').open('xb') as f:
            for _ in range(64):
                f.write(payload)
            f.flush()
            os.fsync(f.fileno())
        foreground = clock()-start
        wait(proc, lambda: uploaded('large.bin', h.hexdigest()))
        report('local_64MiB', proc, foreground_s=round(foreground, 4), cloud_s=round(clock()-start, 3))
        scans = log.read_text().count('reconciled:')
        time.sleep(6.2)
        report('idle_6s', proc, reconciliations=log.read_text().count('reconciled:') - scans)
        if workspace_only:
            assert not json.loads((index.parent / 'queue.json').read_text())
        hits = api('?' + parse.urlencode({'q': f"'{folder}' in parents and trashed=false", 'fields':'files(name,md5Checksum)'}))['files']
        assert len(hits) == 13
        for hit in hits:
            assert uploaded(hit['name'], hit['md5Checksum'])
    return output


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--workspace-only', action='store_true')
    parser.add_argument('binary', type=Path, help='go build -tags drivepairbench')
    parser.add_argument('--create-disposable-drive-folder', action='store_true', required=True)
    args = parser.parse_args()
    creds = json.loads((Path.home()/'.drivepair/auth.json').read_text())
    if creds.pop('read_only', False):
        parser.error('write permission required')
    creds['grant_type'] = 'refresh_token'
    with request.urlopen('https://oauth2.googleapis.com/token', parse.urlencode(creds).encode(), timeout=30) as r:
        token = json.load(r)['access_token']

    def api(path='', method='GET', body=None):
        req = request.Request('https://www.googleapis.com/drive/v3/files'+path, method=method,
                              headers={'Authorization': 'Bearer '+token, 'Content-Type': 'application/json'},
                              data=json.dumps(body).encode() if body else None)
        with request.urlopen(req, timeout=30) as r:
            return json.load(r)

    folder = api('', 'POST', {'name':'drivepair-perf-'+uuid.uuid4().hex, 'mimeType':'application/vnd.google-apps.folder'})['id']
    try:
        with tempfile.TemporaryDirectory(dir=Path.home()) as tmp:
            results = run(args.binary.resolve(), Path(tmp), folder, api, args.workspace_only)
            Path('compare.json').write_text(json.dumps(results, indent=2)+'\n')
    finally:
        api('/'+folder, 'PATCH', {'trashed':True})
        print('Trashed disposable test folder.')


if __name__ == '__main__':
    main()
