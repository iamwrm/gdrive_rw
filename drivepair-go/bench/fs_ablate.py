#!/usr/bin/env python3
"""Loopback-only cost isolation. Overlays affect disposable test binaries, never drivepair."""
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from types import SimpleNamespace
import argparse
import json
import math
import statistics
import subprocess
import tempfile
import threading
import time

from fs import loopback, mounted, save, usage
from worktree import run


def build(path, variant):
    overlay = {}

    def change(file, before, after):
        original = Path(file).resolve()
        body = original.read_text()
        assert body.count(before) == 1, before
        dest = path / file
        dest.write_text(body.replace(before, after))
        overlay[str(original)] = str(dest)

    if variant in ('pin1', 'pin8'):
        change('pairpin_linux.go', 'const pinWidth = 16', 'const pinWidth = ' + variant[3:])
    elif variant == 'poll':
        change('pairwrite_linux.go', 'case <-p.changesReady:', 'case <-((<-chan struct{})(nil)):')
    elif variant == 'wake4':
        change('pairwrite_linux.go', 'time.Sleep(12 * time.Millisecond)', 'time.Sleep(4 * time.Millisecond)')
    else:
        change('pair_linux_test.go', 'p.worker(ctx)', '<-ctx.Done()')
    if variant == 'xattr_probes':
        change('pair_linux.go', 'opts.DisableXAttrs = p.RootID == ""', 'opts.DisableXAttrs = false')
    if variant == 'short_attrs':
        change('pair_linux.go', 'opts.FsName =', 'attr := time.Second; opts.AttrTimeout = &attr; opts.FsName =')
    if variant == 'no_dir_cache':
        change('pairfs_linux.go', 'fuse.FOPEN_CACHE_DIR', '0')
    if variant == 'no_inline_fill':
        change('pairfs_linux.go', 'p.fitsInline(e, remote.Size)', 'false')
    if variant == 'no_force':
        change('pairlog_linux.go', 'unix.Fdatasync(int(j.file.Fd()))', 'error(nil)')
    if variant == 'no_record':
        sig = 'func (p *pairStore) record(durable bool, ds ...pairDelta) error {'
        log = Path('pairlog_linux.go').read_text()
        opened = 'p.log != nil' if 'p.log == nil' in log else 'p.log.file != nil'
        change('pairlog_linux.go', sig, sig + '\n if ' + opened + ' {return nil}')
    spec = path / 'overlay.json'
    spec.write_text(json.dumps(dict(Replace=overlay)))
    binary = path / 'test'
    subprocess.run(['go', 'test', '-c', '-overlay', spec, '-o', binary, '.'], check=True, timeout=90)
    return binary


def parallel(root, jobs=16, count=32):
    # Independent directories avoid the same-parent VFS namespace lock.
    barrier = threading.Barrier(jobs, timeout=30)

    def work(i):
        d = root / str(i)
        d.mkdir()
        dst = d / 'target'
        tmp = d / 'temp'
        barrier.wait()
        samples = []
        for j in range(count):
            start = time.monotonic()
            save(tmp, bytes([j]) * 512)
            tmp.replace(dst)
            samples.append(1000 * (time.monotonic() - start))
        assert dst.read_bytes() == bytes([count - 1]) * 512
        return samples

    with ThreadPoolExecutor(max_workers=jobs) as pool:
        start = time.monotonic()
        times = sorted(t for row in pool.map(work, range(jobs)) for t in row)
        elapsed = time.monotonic() - start
    return dict(jobs=jobs, saves=len(times), wall_s=elapsed, saves_s=len(times) / elapsed,
                p50_ms=statistics.median(times), p95_ms=times[math.ceil(.95 * len(times)) - 1])


def concurrent_saves(root):
    d = root / 'wide'
    d.mkdir()
    return parallel(d, jobs=48, count=20)


def measure(root, pid=None):
    project = root / 'project'
    project.mkdir()
    before = usage(pid) if pid else {}
    start = time.monotonic()
    samples = run(project, 20, 50)
    elapsed = time.monotonic() - start
    after = usage(pid) if pid else {}
    return dict(foreground_s=elapsed, samples=samples, daemon_before=before, daemon_after=after,
                parallel=parallel(root), parallel48=concurrent_saves(root))


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('output', type=Path)
    args = parser.parse_args()
    if not __debug__ or args.output.exists():
        parser.error('assertions required; output must be new')
    results = {}
    variants = ['native', 'local', 'no_force', 'no_record']
    if 'DRIVEPAIR_PAIR_BUFFERED' in Path('pair_linux_test.go').read_text():
        variants.insert(2, 'buffered')
    for variant in variants:
        with tempfile.TemporaryDirectory(dir=Path.home(), prefix='pair-kernel-') as name:
            home = Path(name)
            if variant == 'native':
                assert subprocess.check_output(['findmnt', '-T', home, '-no', 'FSTYPE'], text=True).strip() == 'ext4'
                result = measure(home)
            else:
                binary = build(home, variant)
                opts = SimpleNamespace(binary=binary, buffered=variant == 'buffered')
                with loopback() as mock, mounted(opts, home, mock) as (mnt, proc):
                    result = measure(mnt, proc.pid)
                    assert mock.calls == {'GET': 2}
            results[variant] = result
            print(variant, round(result['foreground_s'], 3), round(result['parallel']['saves_s']),
                  round(result['parallel48']['saves_s']), flush=True)
    with args.output.open('x') as out:
        print(json.dumps(results, indent=2), file=out)


if __name__ == '__main__':
    main()
