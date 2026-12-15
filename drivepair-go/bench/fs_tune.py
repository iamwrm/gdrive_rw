#!/usr/bin/env python3
"""Strict --my-drive comparison. Test binaries only, inside a private EC2 run."""
import argparse
import json
import os
import subprocess
import tempfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from http.server import ThreadingHTTPServer
from pathlib import Path

from fs import ROOT, mounted
from fs_ablate import build
from fs_auto import command, drained, fixture, timed, units


def pin(binary, count, delay):
    with fixture(binary, 'auto') as (opts, home, m):
        m.put('books', 'books', ROOT, None)
        for i in range(count):
            m.put(f'b{i}', str(i), 'books', bytes([i % 256]) * 4096)
        m.scale = delay
        with mounted(opts, home, m) as (root, proc):
            d = root / 'books'
            assert 'books' in os.listdir(root)
            before = m.requests.copy()
            ms = timed(lambda: command(opts, home, 'pin', d))
            calls = m.requests - before
            assert calls == {'list': 1, 'media': count} and not m.throttled, calls
            before = m.requests.copy()
            m.offline = True
            warm = timed(lambda: command(opts, home, 'pin', d))
            assert before == m.requests
            proc.kill()
            proc.wait(timeout=5)
        with mounted(opts, home, m) as (root, _):
            for i in range(count):
                assert (root / 'books' / str(i)).read_bytes() == m.content[f'b{i}']
            assert before == m.requests
        return dict(cold_ms=ms, repin_ms=warm, calls=dict(calls), units=units(calls),
                    offline_after_kill=count)


# Use a blocking wait for rm. Python's subprocess timeout polls with
# increasing sleeps, rounding a millisecond command up to the next poll.
# Apply the deadline to the harness, not to the timed subprocess.
def trash(binary, delay, count, rounds, shell=False):
    with fixture(binary, 'auto') as (opts, home, m):
        for r in range(rounds):
            for i in range(count):
                name = f'.file{r}.sw{chr(97 + i)}'
                m.put(name, name, ROOT, b'old swap')
        m.scale = delay
        rows = []
        with mounted(opts, home, m) as (root, _):
            assert 'doc' in os.listdir(root)
            for r in range(rounds):
                before = m.requests.copy()
                start = time.monotonic()
                if shell:
                    subprocess.run(['bash', '--noprofile', '--norc', '-c', f'rm -- .file{r}.sw*'],
                                   env={'PATH': '/usr/bin:/bin'}, cwd=root, check=True)
                else:
                    for name in root.glob(f'.file{r}.sw?'):
                        name.unlink()
                front = time.monotonic() - start
                while m.calls['metadata_commits'] != (r + 1) * count:
                    assert time.monotonic() - start < 30
                    time.sleep(.0005)
                end = time.monotonic() - start
                drained(opts, home)
                ack = time.monotonic() - start
                calls = m.requests - before
                assert calls == {'get': count, 'update': count} and not m.throttled
                assert all(m.objects[f'.file{r}.sw{chr(97 + i)}']['trashed'] for i in range(count))
                rows.append(dict(foreground_ms=front*1000, server_ms=end*1000,
                                 acknowledged_ms=ack*1000, calls=dict(calls), units=units(calls)))
        return rows


def edits(binary, writers, count=256):
    with fixture(binary, 'auto') as (opts, home, m):
        for i in range(2000):
            m.put(f'file{i}', str(i), ROOT, b'x'*512)
        with mounted(opts, home, m) as (root, proc):
            paths = [root / str(i) for i in range(count)]
            for path in paths:
                assert path.read_bytes() == b'x'*512
            before = m.requests.copy()
            gate = threading.Barrier(writers + 1, timeout=20)

            def write(k):
                gate.wait()
                for i in range(k, count, writers):
                    with paths[i].open('r+b', buffering=0) as f:
                        assert f.write(bytes([i % 256])*512) == 512

            with ThreadPoolExecutor(max_workers=writers) as pool:
                futures = [pool.submit(write, k) for k in range(writers)]
                start = time.monotonic()
                gate.wait()
                for job in futures:
                    job.result()
                ms = (time.monotonic() - start)*1000
            assert before == m.requests
            proc.kill()
            proc.wait(timeout=5)
        m.offline = True
        with mounted(opts, home, m) as (root, _):
            for i, path in enumerate(paths):
                assert path.read_bytes() == bytes([i % 256])*512
        return dict(writers=writers, count=count, ms=ms, verified_after_kill=True)


def bulk(binary, count=480):
    with fixture(binary, 'auto') as (opts, home, m):
        m.put('work', 'work', ROOT, None)
        for i in range(6000):
            m.put(f'keep{i}', str(i), 'work', b'cold')
        for i in range(count):
            m.put(f'swap{i}', f'.test.md.sw{i:04d}', 'work', b'swap')
        with mounted(opts, home, m) as (root, _):
            d = root / 'work'
            assert len(os.listdir(d)) == 6000 + count
            before = m.requests.copy()
            start = time.monotonic()
            subprocess.run(['bash', '--noprofile', '--norc', '-c', 'rm -- .test.md.sw*'],
                           env={'PATH': '/usr/bin:/bin'}, cwd=d, check=True)
            ms = (time.monotonic() - start)*1000
            while m.calls['metadata_commits'] != count:
                assert time.monotonic() - start < 60
                time.sleep(.002)
            end = (time.monotonic() - start)*1000
            drained(opts, home)
            ack = (time.monotonic() - start)*1000
            assert len(os.listdir(d)) == 6000
            calls = m.requests - before
            assert calls == {'get': count, 'update': count} and not m.throttled
            assert all(m.objects[f'swap{i}']['trashed'] for i in range(count))
        return dict(count=count, foreground_ms=ms, server_ms=end, acknowledged_ms=ack,
                    calls=dict(calls), units=units(calls))


def main():
    p = argparse.ArgumentParser()
    p.add_argument('binary', type=Path)
    p.add_argument('output', type=Path)
    p.add_argument('--delay', type=float, default=.1)
    p.add_argument('--files', type=int, default=64)
    p.add_argument('--only', choices=['pin', 'trash', 'local', 'shell'])
    p.add_argument('--ablate', action='store_true', help='also compare pin widths and metadata wakeups')
    a = p.parse_args()
    if not __debug__ or a.output.exists() or not 0 <= a.delay <= .6 or not 1 <= a.files <= 80:
        p.error('assertions required, use fresh output, 0..0.6 s delay, 1..80 files')
    # Avoid TCP listen-backlog retransmissions when comparing fan-out widths.
    ThreadingHTTPServer.request_queue_size = 64
    b = a.binary.resolve()
    report = dict(base_s=a.delay, files=a.files)
    if a.only in (None, 'pin'):
        report['pin'] = pin(b, a.files, a.delay)
    if a.only in (None, 'trash'):
        report['single_loopback'] = trash(b, 0, 1, 12)
        report['ten_loopback'] = trash(b, 0, 10, 8)
        report['ten_delayed'] = trash(b, a.delay, 10, 2)
    if a.only in (None, 'local'):
        report['edits'] = [edits(b, w) for w in (1, 16, 48)]
        report['bulk'] = bulk(b)
    if a.only == 'shell':
        report['ten_shell'] = trash(b, a.delay, 10, 4, shell=True)
    if a.ablate:
        for variant in ('pin1', 'pin8', 'poll', 'wake4'):
            with tempfile.TemporaryDirectory(dir=Path.home(), prefix='pair-overlay-') as temp:
                binary = build(Path(temp), variant)
                binary.with_name('drivepair').symlink_to(b.with_name('drivepair'))
                if variant.startswith('pin'):
                    report[variant] = pin(binary, a.files, a.delay)
                else:
                    report[variant] = dict(single_loopback=trash(binary, 0, 1, 12),
                                           ten_loopback=trash(binary, 0, 10, 8),
                                           ten_delayed=trash(binary, a.delay, 10, 2))
    with a.output.open('x') as f:
        print(json.dumps(report, indent=2), file=f)


if __name__ == '__main__':
    main()
