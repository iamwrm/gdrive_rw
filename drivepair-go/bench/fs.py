#!/usr/bin/env python3
import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from email import policy
from email.parser import BytesParser
import hashlib
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import re
import resource
import shutil
import subprocess
import tempfile
import threading
import time
import urllib.parse

from worktree import run


FOLDER = 'application/vnd.google-apps.folder'
ROOT = 'test-folder'
API = '/drive/v3/files'
QUOTED = r"'((?:[^'\\]|\\['\\])*)'"
TARGET = QUOTED + r' in parents(?: and name = ' + QUOTED + r')?'


def list_targets(query):
    if query.startswith('trashed = false and '):
        term = r'\(' + TARGET + r'\)'
        assert re.fullmatch(r'trashed = false and \(' + term + '(?: or ' + term + r')*\)', query), query
    else:
        term = TARGET.replace(' in parents', ' in parents and trashed = false')
        assert re.fullmatch(term, query), query
    for m in re.finditer(term, query):
        yield tuple(re.sub(r'\\(.)', r'\1', v) if v is not None else None for v in m.groups())


class Mock:
    def __init__(self):
        self.lock = threading.Lock()
        self.objects = {}
        self.content = {}
        self.calls = Counter()
        self.lookups = Counter()
        self.reads = Counter()
        self.counter = 0
        self.sessions = {}
        self.offline = self.lose_ack = False
        self.started = threading.Event()
        self.gate = threading.Event()
        self.gate.set()
        self.put(ROOT, 'isolated', 'root', None)
        self.put('doc', 'doc', ROOT, b'original\n')
        self.put('folder', 'folder', ROOT, None)
        self.put('cold', 'cold', 'folder', b'cold' * (1 << 20))
        self.put('conflict', 'conflict', ROOT, b'base')
        self.put('unread', 'unread', ROOT, b'do not download')

    def put(self, uid, name, parent, data):
        old = self.objects.get(uid, {})
        obj = dict(id=uid, name=name, parents=[parent], version=str(int(old.get('version', 0)) + 1),
                   mimeType=FOLDER if data is None else 'application/octet-stream',
                   modifiedTime='2026-01-01T00:00:00Z')
        if data is not None:
            obj.update(size=str(len(data)), md5Checksum=hashlib.md5(data).hexdigest())
            self.content[uid] = data
        self.objects[uid] = obj
        return obj

    def before_request(self, handler):
        pass

    def request(self, handler, body):
        url = urllib.parse.urlsplit(handler.path)
        q = dict(urllib.parse.parse_qsl(url.query))
        path = url.path
        uid = path.split('/')[-1]
        method = handler.command
        self.calls[method] += 1
        if self.offline:
            return 503, {}, {}
        if method == 'GET' and path == API + '/generateIds':
            count = int(q['count'])
            assert 1 <= count <= 1000 and q['space'] == 'drive'
            self.calls['generateIds'] += 1
            self.counter += count
            return 200, {}, {'ids': [f'new-{self.counter - i}' for i in range(count)]}
        if method == 'GET' and path == API:
            targets = list(list_targets(q['q']))
            self.lookups.update(targets)
            by_parent = {}
            for parent, name in targets:
                by_parent.setdefault(parent, set()).add(name)
            matches = [o for o in self.objects.values() if o['parents'] and
                       (names := by_parent.get(o['parents'][0])) and (None in names or o['name'] in names)]
            return 200, {}, {'files': matches}
        if method == 'GET':
            self.reads[uid] += 1
            if uid not in self.objects:
                return 404, {}, {}
            if q.get('alt') == 'media':
                self.calls['media'] += 1
                self.calls['download_bytes'] += len(self.content[uid])
                return 200, {}, self.content[uid]
            return 200, {}, self.objects[uid]
        if method == 'PUT':
            uid, name, parent = self.sessions.pop(path)
            data = body
        else:
            data = None
            if q.get('uploadType') == 'multipart':
                envelope = b'Content-Type: ' + handler.headers['Content-Type'].encode() + b'\r\n\r\n' + body
                meta, binary = BytesParser(policy=policy.default).parsebytes(envelope).iter_parts()
                attrs = json.loads(meta.get_payload(decode=True))
                data = binary.get_payload(decode=True)
            else:
                attrs = json.loads(body)
            if method == 'POST':
                uid, name, parent = attrs['id'], attrs['name'], attrs['parents'][0]
                if uid in self.objects:
                    return 409, {}, {}
            else:
                assert method == 'PATCH' and path.startswith('/upload' + API + '/')
                name, parent = self.objects[uid]['name'], self.objects[uid]['parents'][0]
            if q.get('uploadType') == 'resumable':
                path = '/sessions/' + uid
                self.sessions[path] = uid, name, parent
                return 200, {'Location': self.endpoint + path}, {}
        assert self.objects[parent]['mimeType'] == FOLDER and parent != 'root'
        self.calls['commits'] += 1
        self.calls['upload_bytes'] += len(data or b'')
        result = self.put(uid, name, parent, data)
        if self.lose_ack:
            self.lose_ack = False
            return 503, {}, {}
        return 200, {}, result


class Handler(BaseHTTPRequestHandler):
    def handle_api(self):
        mock = self.server.mock
        body = self.rfile.read(int(self.headers.get('Content-Length', 0)))
        if self.command != 'GET':
            mock.started.set()
            if not mock.gate.wait(timeout=12):
                self.send_error(503)
                return
        mock.before_request(self)
        with mock.lock:
            code, headers, obj = mock.request(self, body)
        payload = obj if isinstance(obj, bytes) else json.dumps(obj).encode()
        self.send_response(code)
        for k, v in headers.items():
            self.send_header(k, v)
        self.send_header('Content-Length', str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)

    do_GET = do_POST = do_PATCH = do_PUT = handle_api

    def log_message(self, *args):
        pass


@contextmanager
def loopback(factory=Mock):
    with ThreadingHTTPServer(('127.0.0.1', 0), Handler) as server:
        server.mock = factory()
        server.mock.endpoint = 'http://127.0.0.1:%d' % server.server_port
        threading.Thread(target=server.serve_forever, daemon=True).start()
        try:
            yield server.mock
        finally:
            server.shutdown()


def wait(condition, seconds=30):
    end = time.monotonic() + seconds
    while time.monotonic() < end:
        if condition():
            return
        time.sleep(.05)
    raise TimeoutError('condition did not become true')


def unmount(mnt):
    mp = str(mnt).replace(' ', r'\040')
    if any(line.split()[4] == mp for line in Path('/proc/self/mountinfo').read_text().splitlines()):
        subprocess.run(['fusermount3', '-u', str(mnt)], check=True, timeout=10)


@contextmanager
def mounted(args, home, mock, profile=False):
    mnt = home / 'mnt'
    mnt.mkdir(exist_ok=True)
    env = dict(os.environ, HOME=str(home), DRIVEPAIR_PAIR_MOCK=mock.endpoint,
               DRIVEPAIR_PAIR_VARIANT=getattr(args, 'variant', ''),
               DRIVEPAIR_PAIR_BUFFERED='1' if getattr(args, 'buffered', False) else '0')
    profiling = []
    if profile and args.profile:
        profiling = ['-test.cpuprofile=' + str(args.profile) + '.cpu',
                     '-test.mutexprofile=' + str(args.profile) + '.mutex',
                     '-test.blockprofile=' + str(args.profile) + '.block']
    ready = home / 'mount-ready'
    ready.unlink(missing_ok=True)
    proc = subprocess.Popen([args.binary, '-test.run=^TestPairKernelServer$', '-test.timeout=6m', *profiling], env=env)
    try:
        wait(lambda: proc.poll() is not None or (ready.exists() and os.path.ismount(mnt)), 15)
        if proc.poll() is not None:
            raise RuntimeError('FUSE server exited early')
        yield mnt, proc
    finally:
        mock.gate.set()
        try:
            unmount(mnt)
            rc = proc.wait(timeout=20)
            if rc not in (0, -9):
                raise RuntimeError(f'FUSE server exited {rc}')
        finally:
            if proc.poll() is None:
                proc.kill()
                proc.wait(timeout=5)
                unmount(mnt)


def pending(binary, home, folder):
    status = subprocess.check_output([binary, 'fs', '--folder', folder, '--status'],
                                     env=dict(os.environ, HOME=str(home)), text=True, timeout=10)
    attempts = re.findall(r'^pending inode=\d+ parent=\d+ name=.* attempts=(\d+) ', status, re.M)
    assert len(attempts) == int(re.search(r'^\d+ entries, (\d+) pending,', status, re.M)[1])
    return list(map(int, attempts))


def save(path, data):
    with path.open('wb') as f:
        f.write(data)
        f.flush()
        os.fsync(f.fileno())


def timed(op):
    start = time.monotonic()
    op()
    return round((time.monotonic() - start) * 1000, 3)


def usage(pid):
    proc = Path('/proc') / str(pid)
    stat = (proc / 'stat').read_text().split()
    status = (proc / 'status').read_text()
    return dict(cpu_s=(int(stat[13]) + int(stat[14])) / os.sysconf('SC_CLK_TCK'),
                peak_rss_kib=int(re.search(r'VmHWM:\s+(\d+)', status)[1]),
                **{k: int(v) for k, v in re.findall(r'^(read_bytes|write_bytes): (\d+)',
                                                     (proc / 'io').read_text(), re.M)})


def exercise(args, home, m, report):
    def queue():
        return pending(args.drivepair, home, ROOT)

    with mounted(args, home, m) as (root, proc):
        report['cold_list_ms'] = timed(lambda: list(root.iterdir()))
        assert m.calls['media'] == 0 and m.calls['GET'] == 2, m.calls
        cold = root / 'folder/cold'
        assert cold.stat().st_size == 4 << 20 and m.calls['media'] == 0
        with ThreadPoolExecutor(max_workers=4) as pool:
            start = time.monotonic()
            assert all(b == m.content['cold'] for b in pool.map(lambda _: cold.read_bytes(), range(4)))
            report['cold_4_parallel_reads_ms'] = (time.monotonic() - start) * 1000
        assert m.calls['media'] == 1
        doc = root / 'doc'
        assert doc.read_bytes() == b'original\n'
        before = m.calls.copy()
        report['warm_4MiB_ms'] = timed(cold.read_bytes)
        report['warm_list_ms'] = timed(lambda: list(root.iterdir()))
        assert m.calls == before
        report['hot_api_delta'] = dict(m.calls - before)
        m.offline = True
        with doc.open('r+b', buffering=0) as a, doc.open('rb', buffering=0) as b:
            a.write(b'A')
            assert b.read(1) == b'A'
            old = os.fstat(a.fileno()).st_ino
            tmp = root / '.save'
            save(tmp, b'durable')
            tmp.replace(doc)
            assert doc.stat().st_ino != old and doc.read_bytes() == b'durable'
            a.write(b'x')
            b.seek(0)
            assert b.read() == b'Axiginal\n'
        swap = root / '.notes.txt.swp'
        with swap.open('xb') as f:
            swap.unlink()
            f.write(b'local only')
        assert not swap.exists()
        wait(lambda: any(queue()), 8)
        assert cold.read_bytes() == m.content['cold']
        proc.kill()
        proc.wait(timeout=5)
    before = m.calls.copy()
    with mounted(args, home, m) as (root, proc):
        doc = root / 'doc'
        assert doc.read_bytes() == b'durable' and list(root.iterdir()) and m.calls == before
        m.offline = False
        wait(lambda: not queue())
        assert m.content['doc'] == b'durable'
        m.started.clear()
        m.gate.clear()
        save(doc, b'first')
        assert m.started.wait(8)
        report['save_while_cloud_stalled_ms'] = timed(lambda: save(doc, b'second'))
        assert not m.gate.is_set() and doc.read_bytes() == b'second'
        m.gate.set()
        wait(lambda: not queue())
        assert m.content['doc'] == b'second'
        m.lose_ack = True
        save(root / 'large', b'x' * (2 << 20))
        wait(lambda: any(queue()), 8)
        assert not m.lose_ack
        commits = m.calls['commits']
        proc.kill()
        proc.wait(timeout=5)
    with mounted(args, home, m, profile=True) as (root, proc):
        doc = root / 'doc'
        assert (root / 'large').read_bytes() == b'x' * (2 << 20)
        wait(lambda: not queue())
        assert m.calls['commits'] == commits
        report['lost_ack_restart_extra_commits'] = m.calls['commits'] - commits
        large = [k for k, v in m.objects.items() if v['name'] == 'large']
        assert len(large) == 1 and m.content[large[0]] == b'x' * (2 << 20)
        (root / 'large').unlink()
        assert not (root / 'large').exists() and large[0] in m.objects
        calls = m.calls.copy()
        start = time.monotonic()
        for i in range(10):
            save(root / 'save.tmp', str(i).encode())
            (root / 'save.tmp').replace(doc)
        report['10_atomic_saves_foreground_ms'] = (time.monotonic() - start) * 1000
        wait(lambda: not queue())
        report['10_atomic_saves_cloud_ms'] = (time.monotonic() - start) * 1000
        report['10_atomic_saves_api'] = dict(m.calls - calls)
        assert m.content['doc'] == b'9' and m.calls['commits'] - calls['commits'] == 1
        assert m.calls['media'] == 2
        if not args.verify_only:
            project = root / 'project'
            project.mkdir()
            before = m.calls.copy()
            before_usage = usage(proc.pid)
            start = time.monotonic()
            report['fs'] = run(project, args.rounds, args.files)
            report['workload_foreground_s'] = time.monotonic() - start
            wait(lambda: not queue(), 100)
            report['workload_cloud_s'] = time.monotonic() - start
            report['workload_api'] = dict(m.calls - before)
            report['daemon_before'] = before_usage
            report['daemon_after'] = usage(proc.pid)
            assert not any(v['name'].endswith(('.swp', '.pyc', '.o')) for v in m.objects.values())
            projects = [uid for uid, obj in m.objects.items() if obj['name'] == 'project' and obj['parents'] == [ROOT]]
            assert len(projects) == 1
            notes = [uid for uid, obj in m.objects.items() if obj['name'] == 'notes.txt' and obj['parents'] == projects]
            assert len(notes) == 1 and m.content[notes[0]] == (project / 'notes.txt').read_bytes()
        target = root / 'conflict'
        assert target.read_bytes() == b'base'
        with m.lock:
            m.put('conflict', 'conflict', ROOT, b'external')
        save(target, b'local')
        wait(lambda: any(queue()), 8)
        assert target.read_bytes() == b'local' and m.content['conflict'] == b'external'
        report['conflict_pending'] = len(queue())
        report['total_api'] = dict(m.calls)


def crash_loop(args, home, mock, report):
    mock.offline = True
    state = home / '.drivepair/fs-v1' / ROOT
    rotations = 0
    for i in range(args.crash_rounds + 1):
        with mounted(args, home, mock) as (root, proc):
            scratch = root / '__pycache__'
            scratch.mkdir(exist_ok=True)
            small, blob = scratch / 'small', scratch / 'blob'
            if i:
                assert small.read_bytes() == bytes([i]) * 8192
                assert blob.read_bytes() == bytes([i]) * 32768
                assert not (scratch / 'tmp').exists()
                assert not (scratch / 'deleted').exists()
            if i == args.crash_rounds:
                break
            with (scratch / 'tmp').open('wb') as f:
                f.write(bytes([i + 1]) * 8192)
            (scratch / 'tmp').replace(small)
            if args.buffered:
                dfd = os.open(scratch, os.O_DIRECTORY)
                try:
                    os.fsync(dfd)
                finally:
                    os.close(dfd)
            save(blob, bytes([i + 1]) * 32768)
            save(scratch / 'deleted', b'gone')
            (scratch / 'deleted').unlink()
            ready = threading.Event()
            journal = json.loads((state / 'index.json').read_bytes())['Journal']

            def churn():
                try:
                    with (scratch / 'busy').open('wb', buffering=0) as f:
                        for j in range(2000):
                            os.pwrite(f.fileno(), bytes([j % 255]) * 16384, 0)
                            if j == 200:
                                ready.set()
                except OSError:
                    if proc.poll() is None and not ready.is_set():
                        raise

            with ThreadPoolExecutor(max_workers=1) as pool:
                future = pool.submit(churn)
                assert ready.wait(15)
                assert small.read_bytes() == bytes([i + 1]) * 8192
                assert journal != json.loads((state / 'index.json').read_bytes())['Journal']
                rotations += 1
                assert not future.done()
                proc.kill()
                proc.wait(timeout=5)
                future.result(timeout=5)
    report['kills_during_wal_traffic'] = rotations


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('binary', type=Path, help='go test -c output, not drivepair')
    parser.add_argument('--verify-only', action='store_true')
    parser.add_argument('--buffered', action='store_true', help='explicitly test weaker close/rename durability')
    parser.add_argument('--profile', type=Path, help='write CPU, mutex and block profiles with this prefix')
    parser.add_argument('--json', type=Path, help='also save the result in a new file')
    parser.add_argument('--crash-rounds', type=int, default=0, choices=range(21))
    parser.add_argument('--rounds', type=int, default=5)
    parser.add_argument('--files', type=int, default=16)
    args = parser.parse_args()
    args.binary = args.binary.resolve()
    args.drivepair = args.binary.with_name('drivepair')
    if not args.drivepair.is_file():
        parser.error('build drivepair next to the test binary for offline --status')
    if not 1 <= args.files <= 50 or not 1 <= args.rounds <= 20 or not __debug__:
        parser.error('require assertions, 1..50 files and 1..20 rounds')
    home = Path(tempfile.mkdtemp(prefix='pair-kernel-', dir=Path.home()))
    print('isolated kernel test:', home, flush=True)
    report = dict(rounds=args.rounds, files_per_language=args.files, buffered=args.buffered)
    if not args.verify_only:
        native = home / 'native'
        native.mkdir()
        report['native_type'] = subprocess.check_output(['findmnt', '-T', native, '-no', 'FSTYPE'], text=True).strip()
        assert report['native_type'] == 'ext4'
        sample = home / 'sample'
        save(sample, b'cold' * (1 << 20))
        with sample.open('rb') as src:
            os.posix_fadvise(src.fileno(), 0, 0, os.POSIX_FADV_DONTNEED)
        with ThreadPoolExecutor(max_workers=4) as pool:
            start = time.monotonic()
            assert all(b == b'cold' * (1 << 20) for b in pool.map(lambda _: sample.read_bytes(), range(4)))
            report['native_cold_hint_4_parallel_reads_ms'] = (time.monotonic() - start) * 1000
        report['native_warm_4MiB_ms'] = timed(sample.read_bytes)
        report['native'] = run(native, args.rounds, args.files)
    with loopback() as mock:
        exercise(args, home, mock, report)
        if args.crash_rounds:
            crash_loop(args, home, mock, report)
    report['children_maxrss_kib'] = resource.getrusage(resource.RUSAGE_CHILDREN).ru_maxrss
    if args.json:
        with args.json.open('x') as out:
            print(json.dumps(report, indent=2), file=out)
    print(json.dumps(report, indent=2), flush=True)
    unmount(home / 'mnt')
    shutil.rmtree(home)


if __name__ == '__main__':
    main()
