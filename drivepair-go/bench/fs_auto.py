#!/usr/bin/env python3
import argparse
from collections import Counter
from contextlib import contextmanager
import json
import os
from pathlib import Path
import subprocess
import tempfile
import time
from types import SimpleNamespace
from urllib.parse import parse_qs, urlsplit

from fs import API, ROOT, Mock, loopback, mounted, wait


UNITS = dict(get=5, list=100, media=200, update=50, create=50, put=0)
WEIGHT = dict(get=.75, list=1.2, media=1, update=1.3, create=1.3, put=1)


class Model(Mock):
    def __init__(self):
        super().__init__()
        self.objects[ROOT]['parents'] = []
        self.objects[ROOT]['name'] = 'My Drive'
        self.requests = Counter()
        self.scale = 0
        self.limit = self.tokens = 325000
        self.tick = time.monotonic()
        self.throttled = 0
        self.throttle_status = 429
        self.lost = False

    def before_request(self, handler):
        url = urlsplit(handler.path)
        method = handler.command
        q = parse_qs(url.query)
        kind = ('put' if method == 'PUT' else 'update' if method == 'PATCH' else 'create' if method == 'POST' else
                'list' if url.path == API else 'media' if 'alt' in q else 'get')
        with self.lock:
            self.requests[kind] += 1
            now = time.monotonic()
            self.tokens = min(self.limit, self.tokens + (now - self.tick) * self.limit / 60)
            self.tick = now
            handler.limited = self.tokens < UNITS[kind]
            if handler.limited:
                self.throttled += 1
            else:
                self.tokens -= UNITS[kind]
        if self.scale:
            time.sleep(self.scale * WEIGHT[kind])

    def request(self, handler, body):
        url = urlsplit(handler.path)
        method = handler.command
        q = parse_qs(url.query)
        uid = url.path.split('/')[-1]
        if handler.limited:
            return self.throttle_status, {'Retry-After': '3'}, {'error': {
                'errors': [{'reason': 'userRateLimitExceeded'}]}}
        if self.offline:
            return 503, {}, {}
        if url.path == API + '/root':
            return 200, {}, self.objects[ROOT]
        if method == 'PATCH' and url.path.startswith(API + '/'):
            f = self.objects[uid]
            if handler.headers.get('If-Match') != '"' + f['version'] + '"':
                return 412, {}, {}
            update = json.loads(body)
            assert set(update) in ({'trashed'}, {'name'})
            if 'addParents' in q:
                assert q['removeParents'] == f['parents']
                f['parents'] = q['addParents']
            f.update(update, version=str(int(f['version']) + 1))
            self.calls['metadata_commits'] += 1
            if self.lost:
                self.lost = False
                return 503, {}, {}
            return 200, {}, f
        code, headers, data = super().request(handler, body)
        if method == 'GET' and url.path == API:
            data['files'] = [x for x in data['files'] if not x.get('trashed')]
        if isinstance(data, dict) and 'version' in data:
            headers['ETag'] = '"' + data['version'] + '"'
        return code, headers, data


@contextmanager
def fixture(binary, variant):
    opts = SimpleNamespace(binary=binary, variant=variant)
    with tempfile.TemporaryDirectory(dir=Path.home(), prefix='pair-kernel-') as name, loopback(Model) as mock:
        home = Path(name)
        (home / '.drivepair').mkdir(mode=0o700)
        (home / '.drivepair/auth.json').write_text('{}')
        yield opts, home, mock


def command(opts, home, *args, check=True):
    return subprocess.run([opts.binary.with_name('drivepair'), *args], env=dict(os.environ, HOME=str(home)),
                          text=True, capture_output=True, check=check, timeout=60)


def status(opts, home):
    return command(opts, home, 'fs', '--my-drive', '--status').stdout


def drained(opts, home):
    wait(lambda: ', 0 pending,' in status(opts, home), 120)


def timed(fn):
    start = time.monotonic()
    fn()
    return 1000 * (time.monotonic() - start)


def units(calls):
    return sum(UNITS[k] * n for k, n in calls.items())


def sample(binary, variant, count, scale):
    with fixture(binary, variant) as (opts, home, m):
        m.put('work', 'work', ROOT, None)
        for i in range(count):
            m.put(f'swap{i}', '.test.md.sw' + chr(97 + i), 'work', b'old swap')
        m.put('read', 'read', 'work', b'cached')
        m.put('move', 'move', 'work', b'not downloaded')
        m.scale = scale
        with mounted(opts, home, m) as (root, _):
            d = root / 'work'
            result = {}
            def measure(name, op, ready=None):
                before = m.requests.copy()
                start = time.monotonic()
                ms = timed(op)
                foreground = m.requests - before
                if ready:
                    wait(ready, 120)
                    if variant != 'legacy':
                        drained(opts, home)
                end = (time.monotonic() - start) * 1000
                calls = m.requests - before
                result[name] = dict(foreground_ms=ms, total_ms=end, started_by_return=dict(foreground),
                                    calls=dict(calls), units=units(calls))

            def listing():
                assert len(os.listdir(d)) == count + 2

            def read():
                assert (d / 'read').read_bytes() == b'cached'

            measure('first_list', listing)
            assert not m.requests['media']
            measure('warm_list', listing)
            measure('cold_read', read)
            measure('warm_read', read)
            if variant != 'legacy':
                assert not result['warm_list']['calls'] and not result['warm_read']['calls']
            def remove():
                subprocess.run(['bash', '--noprofile', '--norc', '-c', 'rm -- .test.md.sw*'], cwd=d,
                               env={'PATH': '/usr/bin:/bin'}, check=True)
            measure('rm', remove, lambda: m.calls['metadata_commits'] == count)
            assert all(m.objects[f'swap{i}']['trashed'] for i in range(count))
            assert not list(d.glob('.test.md.sw*'))
            measure('rename', lambda: (d / 'move').rename(d / 'renamed'),
                    lambda: m.objects['move']['name'] == 'renamed')
            assert not result['rename']['calls'].get('media')
            def edit():
                with (d / 'read').open('r+b') as f:
                    f.write(b'edited')
            measure('save', edit,
                    lambda: m.content['read'] == b'edited')
            if variant == 'auto':
                measure('pin', lambda: command(opts, home, 'pin', root / 'folder'))
                before = m.requests.copy()
                def offline():
                    assert (root / 'folder/cold').read_bytes() == m.content['cold']
                m.offline = True
                measure('pinned_read_4MiB', offline)
                assert m.requests == before
                m.offline = False
            assert not m.throttled
            return result


def verify(binary):
    out = {}
    with fixture(binary, 'tiny') as (opts, home, m):
        def refresh(ok=True):
            res = command(opts, home, 'refresh', home / 'mnt', check=False)
            assert (res.returncode == 0) == ok, res
        (home / 'mnt').mkdir()
        refresh(False)
        m.put('inner', 'inner', 'folder', b'old')
        with mounted(opts, home, m) as (root, _):
            doc, inner = root / 'doc', root / 'folder/inner'
            assert doc.read_bytes() == b'original\n'
            command(opts, home, 'pin', root / 'folder')
            assert inner.read_bytes() == b'old'
            m.put('inner', 'inner', 'folder', b'new')
            m.put('doc', 'doc', ROOT, b'remote content')
            with doc.open('rb') as held:
                refresh(False)
                assert held.read() == b'original\n'
            refresh()
            assert doc.read_bytes() == b'remote content'
            assert inner.read_bytes() == b'new'
            m.put('unread', 'unread', ROOT, b'new cold content')
            refresh()
            assert (root / 'unread').read_bytes() == b'new cold content'
            m.put('inner', 'inner', 'folder', b'bad')
            m.content['inner'] = b'xxx'
            refresh(False)
            assert inner.read_bytes() == b'new'
            m.put('inner', 'inner', 'folder', b'new')
            m.offline = True
            doc.write_bytes(b'pending')
            refresh(False)
            assert doc.read_bytes() == b'pending'
        m.offline = True
        with mounted(opts, home, m) as (root, _):
            assert (root / 'folder/inner').read_bytes() == b'new'
        log = command(opts, home, 'history', '--pull', '--since', '24h').stdout
        assert 'REFRESH' in log and 'METADATA' in log and 'DOWNLOAD' in log and 'PUSH' not in log
        assert 'FAILED' in command(opts, home, 'history', '--failed').stdout
        assert len(command(opts, home, 'history', '-n', '1').stdout.splitlines()) == 1
        assert not command(opts, home, 'history', '--since', '1ns').stdout
        out['refresh'] = 'open file, pin, checksum failure and offline replay'
    with fixture(binary, 'tiny') as (opts, home, m):
        m.put('sub', 'sub', 'folder', None)
        m.put('nested', 'nested', 'sub', b'pin me')
        with mounted(opts, home, m) as (root, proc):
            d = root / 'folder'
            assert command(opts, home, 'pin', root, check=False).returncode != 0
            assert command(opts, home, 'pin', home, check=False).returncode != 0
            assert 'folder' in os.listdir(root)
            m.offline = True
            assert command(opts, home, 'pin', d, check=False).returncode != 0
            assert 'pin-incomplete' in status(opts, home)
            m.offline = False
            command(opts, home, 'pin', d)
            assert m.calls['media'] == 2
            before = m.requests.copy()
            command(opts, home, 'pin', d)
            assert before == m.requests
            assert 'pinned inode=' in status(opts, home)
            proc.kill()
            proc.wait(timeout=5)
        m.offline = True
        with mounted(opts, home, m) as (root, _):
            time.sleep(.45)
            assert (root / 'folder/cold').read_bytes() == m.content['cold']
            assert (root / 'folder/sub/nested').read_bytes() == b'pin me'
            assert m.requests == before
            command(opts, home, 'unpin', root / 'folder')
            assert 'pinned inode=' not in status(opts, home)
            time.sleep(.55)
        m.offline = False
        with mounted(opts, home, m) as (root, _):
            assert (root / 'folder/sub/nested').read_bytes() == b'pin me'
            assert m.calls['media'] == 3
        out['pin'] = 'offline restart with zero cache budget, idempotent repin, unpin eviction'

    with fixture(binary, 'auto') as (opts, home, m):
        m.put('src', 'src', ROOT, b'bytes')
        m.put('bin', 'bin', ROOT, None)
        m.put('move', 'move', ROOT, b'still cold')
        with mounted(opts, home, m) as (root, proc):
            assert os.listdir(root) and not os.listdir(root / 'bin')
            assert os.listdir(root / 'folder')
            assert (root / 'doc').read_bytes() == b'original\n'
            m.offline = True
            (root / 'fresh').mkdir()
            (root / 'src').rename(root / 'middle')
            (root / 'middle').rename(root / 'fresh/last')
            (root / 'move').rename(root / 'moved')
            (root / 'moved').unlink()
            (root / 'bin').rmdir()
            (root / 'folder').rename(root / 'renamed-dir')
            (root / '.test.md.swp').write_bytes(b'swap')
            (root / 'test_md.swp').write_bytes(b'local too')
            (root / 'new').write_bytes(b'local')
            (root / 'new').replace(root / 'doc')
            assert (root / 'doc').read_bytes() == b'local'
            assert m.calls['media'] == 1
            assert status(opts, home).count('pending change=') == 6
            proc.kill()
            proc.wait(timeout=5)
        with mounted(opts, home, m) as (root, _):
            assert (root / 'doc').read_bytes() == b'local'
            assert (root / '.test.md.swp').read_bytes() == b'swap'
            assert not (root / 'bin').exists() and not (root / 'move').exists()
            assert os.listdir(root / 'fresh') == ['last']
            assert 'cold' in os.listdir(root / 'renamed-dir')
            m.offline = False
            drained(opts, home)
            assert m.content['doc'] == b'local'
            dst = m.objects['src']
            assert dst['name'] == 'last' and m.objects[dst['parents'][0]]['name'] == 'fresh'
            assert m.objects['move']['trashed'] and m.objects['bin']['trashed']
            assert m.objects['folder']['name'] == 'renamed-dir'
            assert m.calls['metadata_commits'] == 6 and m.calls['media'] == 1
            assert not any(x['name'].endswith('.swp') for x in m.objects.values())
            assert (root / 'fresh/last').read_bytes() == b'bytes'
        log = command(opts, home, 'history', '--push').stdout
        assert 'PULL' not in log and '.swp' not in log
        assert 'MOVE' in log and '"middle" -> "fresh/last"' in log
        assert all(op in log for op in ('RENAME', 'TRASH', 'MKDIR', 'UPDATE'))
        out['offline'] = 'six ordered metadata actions + mkdir + replacement + private swap across SIGKILL'

    with fixture(binary, 'auto') as (opts, home, m):
        with mounted(opts, home, m) as (root, proc):
            assert os.listdir(root)
            m.lost = True
            (root / 'doc').rename(root / 'done')
            wait(lambda: 'attempts=1' in status(opts, home), 6)
            assert m.objects['doc']['name'] == 'done'
            proc.kill()
            proc.wait(timeout=5)
        with mounted(opts, home, m) as (root, _):
            drained(opts, home)
            assert (root / 'done').read_bytes() == b'original\n'
            assert m.calls['metadata_commits'] == 1
            m.lost = True
            (root / 'done').unlink()
            wait(lambda: 'attempts=1' in status(opts, home), 6)
            drained(opts, home)
            assert m.calls['metadata_commits'] == 2
            m.put('conflict', 'conflict', ROOT, b'changed elsewhere')
            (root / 'conflict').unlink()
            wait(lambda: 'attempts=1' in status(opts, home), 6)
            assert not m.objects['conflict'].get('trashed') and m.calls['metadata_commits'] == 2
        out['lost_ack_duplicate_commits'] = 0
        log = command(opts, home, 'history', '--failed', '--push').stdout
        assert 'CONFLICT' in log and '"conflict"' in log and ' OK ' not in log
        out['conflict_pending'] = True

    with fixture(binary, 'auto') as (opts, home, m), mounted(opts, home, m) as (root, _):
        m.put('pages', 'pages', ROOT, None)
        for i in range(35):
            m.put(f'page{i}', str(i), 'pages', b'cached page')
        pages = root / 'pages'
        assert len(os.listdir(pages)) == 35
        m.limit, m.tokens, m.tick = 3000, 0, time.monotonic()
        assert command(opts, home, 'pin', pages, check=False).returncode != 0
        assert 'pin-incomplete' in status(opts, home) and 0 < m.throttled <= 16
        m.limit = m.tokens = 325000
        command(opts, home, 'pin', pages)
        assert m.calls['media'] == 35 and 'pin-incomplete' not in status(opts, home)
        before = m.requests.copy()
        m.offline = True
        assert all((pages / str(i)).read_bytes() == b'cached page' for i in range(35))
        assert before == m.requests
        out['pin_quota_resume'] = dict(files=35, rate_limits=m.throttled)

    with fixture(binary, 'auto') as (opts, home, m):
        with mounted(opts, home, m) as (root, proc):
            assert 'doc' in os.listdir(root)
            files = [root / f'upload-{i}' for i in range(4)]
            for path in files:
                path.write_bytes(b'original')
            proc.kill()
            proc.wait(timeout=5)
        time.sleep(2)
        m.gate.clear()
        with mounted(opts, home, m) as (root, proc):
            expected = Counter([(ROOT, None)] + [(ROOT, p.name) for p in files])
            wait(lambda: m.started.is_set() and m.lookups == expected, 8)
            files[0].write_bytes(b'new generation')
            m.lose_ack = True
            m.gate.set()
            wait(lambda: m.calls['commits'] == 4, 5)
            proc.kill()
            proc.wait(timeout=5)
        with mounted(opts, home, m):
            drained(opts, home)
            for path in files:
                uid, = [uid for uid, obj in m.objects.items() if obj['name'] == path.name]
                assert m.content[uid] == (b'new generation' if path == files[0] else b'original')
            assert m.calls['commits'] == 5 and not m.requests['media']
            out['upload_batch'] = 'four in flight, overwrite, lost ack and SIGKILL without duplicate creates'

    for code in [429, 403]:
        with fixture(binary, 'auto') as (opts, home, m), mounted(opts, home, m) as (root, _):
            assert os.listdir(root)
            m.throttle_status = code
            m.limit, m.tokens, m.tick = 3000, 5, time.monotonic()
            start = time.monotonic()
            ms = timed((root / 'doc').unlink)
            drained(opts, home)
            assert m.throttled and m.objects['doc']['trashed']
            assert time.monotonic() - start >= 3
            out[f'quota_{code}'] = dict(limit=m.limit, initial_units=5, rate_limits=m.throttled, foreground_ms=ms,
                                      cloud_ms=1000 * (time.monotonic() - start))
    return out


def compare(args):
    baseline = sample(args.binary, 'legacy', args.files, 0)
    trace = baseline['rm']
    cost = sum(WEIGHT[k] * n for k, n in trace['calls'].items())
    scale = max(0, args.target_s - trace['foreground_ms'] / 1000) / cost
    output = dict(files=args.files, target_s=args.target_s, calibrated_scale_s=scale,
                  calibration_calls=trace['calls'], weights=WEIGHT, quota_units=UNITS, user_units_per_min=325000)
    for profile, delay in [('loopback', 0), ('regional', .1), ('reported', scale)]:
        if profile == 'reported':
            pilot = sample(args.binary, 'legacy', args.files, scale)
            output['pilot'] = pilot
            delay *= args.target_s * 1000 / pilot['rm']['foreground_ms']
            output['reported_scale_s'] = delay
        results = {}
        for mode in ['legacy', 'serial', 'auto']:
            row = baseline if not delay and mode == 'legacy' else sample(args.binary, mode, args.files, delay)
            results[mode] = row
            print(profile, mode, 'rm ms:', round(row['rm']['foreground_ms'], 2),
                  'cloud ms:', round(row['rm']['total_ms'], 2), 'units:', row['rm']['units'], flush=True)
        output[profile] = results
    return output


def main():
    p = argparse.ArgumentParser()
    p.add_argument('binary', type=Path)
    p.add_argument('output', type=Path)
    p.add_argument('--target-s', type=float, default=24)
    p.add_argument('--files', type=int, default=10, choices=range(1, 27))
    p.add_argument('--verify-only', action='store_true')
    args = p.parse_args()
    args.binary = args.binary.resolve()
    if not __debug__ or not 0 < args.target_s <= 60 or args.output.exists():
        p.error('assertions required, target (0,60], new output only')
    result = {} if args.verify_only else compare(args)
    result['verification'] = verify(args.binary)
    with args.output.open('x') as f:
        print(json.dumps(result, indent=2), file=f)


if __name__ == '__main__':
    main()
