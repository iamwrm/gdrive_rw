#!/usr/bin/env python3
import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from http.server import ThreadingHTTPServer
import json
import math
import os
from pathlib import Path
import shutil
import tempfile
import time

from fs import ROOT, mounted, timed
from fs_ablate import build
from fs_auto import WEIGHT, command, fixture, status, units


def sample(binary, latency, writers, files, dirs):
    names = [f'part-{i}' for i in range(dirs)]
    leaves = [f'note-{i}.txt' for i in range(files)]
    old = [(f'original {i}\n'.encode() * 64) for i in range(files)]
    new = [(f'replacement {i}\n'.encode() * 64) for i in range(files)]
    with fixture(binary, 'auto') as (opts, home, m), mounted(opts, home, m) as (root, proc), \
            ThreadPoolExecutor(writers) as pool:
        assert 'doc' in os.listdir(root)
        seed = set(m.objects)
        m.scale = latency / 1000
        ids = []
        paths = [root / names[i % dirs] / leaf for i, leaf in enumerate(leaves)]
        moved = [root / names[(i + 1) % dirs] / leaf for i, leaf in enumerate(leaves)]

        def create(i):
            paths[i].write_bytes(old[i])

        def move(i):
            paths[i].rename(moved[i])

        def update(i):
            tmp = moved[i].with_suffix('.stage')
            tmp.write_bytes(new[i])
            tmp.replace(moved[i])

        def remove(i):
            shutil.rmtree(root / names[i])

        def verify(op):
            active = set(m.objects) - seed
            assert len(active) == files + dirs and not m.sessions
            if op == 'CREATE':
                by_name = {m.objects[k]['name']: k for k in active}
                ids.extend(by_name[name] for name in names + leaves)
            assert set(ids) == active
            for i, uid in enumerate(ids):
                obj = m.objects[uid]
                assert obj['id'] == uid and bool(obj.get('trashed')) == (op == 'REMOVE')
                if i < dirs:
                    assert obj['parents'] == [ROOT] and obj['name'] == names[i] and uid not in m.content
                else:
                    j = i - dirs
                    assert obj['name'] == leaves[j] and obj['parents'] == [ids[(j + (op != 'CREATE')) % dirs]]
                    assert m.content[uid] == (old if op in ('CREATE', 'MOVE') else new)[j]
            assert not m.throttled and not m.requests['media']
            assert m.counter == files + dirs and active == {f'new-{i+1}' for i in range(m.counter)}

        def verify_requests(op, calls):
            folders, children = ids[:dirs], ids[dirs:]
            if op == 'REMOVE':
                targets = Counter((uid, None) for uid in folders)
                reads = Counter(ids)
            else:
                objects = {'CREATE': ids, 'MOVE': [folders[0], *children], 'UPDATE': children}[op]
                targets = Counter((m.objects[k]['parents'][0], m.objects[k]['name']) for k in objects)
                reads = Counter() if op == 'CREATE' else Counter(objects)
            assert m.lookups - lookups_before == targets, (op, m.lookups - lookups_before, targets)
            actual = m.reads - reads_before
            if op in ('CREATE', 'UPDATE'):
                for uid, n in Counter(m.objects[k]['parents'][0] for k in children).items():
                    assert math.ceil(n/4) <= actual[uid] <= n, (op, uid, n, actual[uid])
                    reads[uid] = actual[uid]
            assert actual == reads, (op, actual, reads)
            generated = m.calls['generateIds'] - generated_before
            assert (math.ceil(count/4) <= generated <= count) if op == 'CREATE' else generated == 0
            gets = sum(reads.values()) + generated
            requests = {'create' if op == 'CREATE' else 'update': count,
                        'get': gets, 'list': m.calls['GET'] - gets_before - gets}
            assert calls == requests, (op, calls, requests)

        for op, action, count in [('CREATE', create, files + dirs), ('MOVE', move, files + 1),
                                  ('UPDATE', update, files), ('REMOVE', remove, files + dirs)]:
            if op != 'CREATE':
                assert sum(len(os.listdir(root / name)) for name in names) == files
            key = 'commits' if op in ('CREATE', 'UPDATE') else 'metadata_commits'
            expected = m.calls[key] + count
            m.tokens = m.limit
            before = m.requests.copy()
            lookups_before, reads_before = m.lookups.copy(), m.reads.copy()
            generated_before, gets_before = m.calls['generateIds'], m.calls['GET']
            start = time.monotonic()
            if op == 'CREATE':
                list(pool.map(lambda name: (root / name).mkdir(), names))
            times = list(pool.map(lambda i: timed(lambda: action(i)), range(dirs if op == 'REMOVE' else files)))
            if op == 'MOVE':
                (root / names[0]).rename(root / 'renamed')
                names[0] = 'renamed'
            front = time.monotonic() - start
            while m.calls[key] < expected:
                assert proc.poll() is None and time.monotonic() - start < 180, (op, m.calls, status(opts, home))
                time.sleep(.002)
            while ', 0 pending, 0 remote names retained/reserved, 0 local only' not in status(opts, home):
                assert time.monotonic() - start < 190, status(opts, home)
                time.sleep(.005)
            with m.lock:
                verify(op)
                calls = m.requests - before
                assert m.calls[key] == expected
                verify_requests(op, calls)
            ack = time.monotonic() - start
            if op == 'MOVE':
                moved = [root / names[(i + 1) % dirs] / leaf for i, leaf in enumerate(leaves)]
            times.sort()
            yield dict(operation=op, files=files, dirs=dirs, writers=writers, latency_ms=latency,
                       foreground_ms=round(front*1000, 2), acknowledged_ms=round(ack*1000, 2),
                       task_p50_ms=times[(len(times)-1)//2], task_p95_ms=times[math.ceil(.95*len(times))-1],
                       calls=dict(calls), generate_ids_calls=m.calls['generateIds'] - generated_before,
                       units=units(calls))
        assert not command(opts, home, 'history', '--failed').stdout


def main():
    p = argparse.ArgumentParser()
    p.add_argument('binary', type=Path)
    p.add_argument('output', type=Path)
    p.add_argument('--ablate', action='store_true', help='also build and run individual Go overlays from the module directory')
    p.add_argument('--ablate-api', action='store_true', help='disable each grouping or preflight overlap in isolation')
    p.add_argument('--writers', nargs='+', type=int, default=[1, 8])
    p.add_argument('--latency', type=int, default=0)
    p.add_argument('--files', type=int, default=1000)
    p.add_argument('--dirs', type=int, default=50)
    a = p.parse_args()
    if not __debug__ or not (2 <= a.dirs <= a.files <= 1000 and 0 <= a.latency <= 500):
        p.error('require assertions, 2..1000 dirs <= files <= 1000, 0..500 ms latency')
    ThreadingHTTPServer.request_queue_size = 64
    WEIGHT.update(dict.fromkeys(WEIGHT, 1))
    binary = a.binary.resolve()
    variants = ['normal']
    if a.ablate:
        variants += ['upload1', 'serial_names', 'metadata4', 'idle']
    if a.ablate_api:
        variants += ['single_ids', 'single_ancestors', 'single_upload_names', 'single_change_names', 'serial_preflight', 'single_intents']
    with a.output.open('x') as out:
        for variant in variants:
            with tempfile.TemporaryDirectory(dir=Path.home(), prefix='pair-overlay-') as tmp:
                server = binary
                if variant != 'normal':
                    server = build(Path(tmp), variant)
                    server.with_name('drivepair').symlink_to(binary.with_name('drivepair'))
                for writers in a.writers:
                    for row in sample(server, a.latency, writers, a.files, a.dirs):
                        row['variant'] = variant
                        print(json.dumps(row), file=out, flush=True)
                        print(row, flush=True)


if __name__ == '__main__':
    main()
