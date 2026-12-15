#!/usr/bin/env python3
"""Kernel FUSE, mock Drive only. Measure directory walks and small cache fills."""
import argparse
import json
import os
from pathlib import Path
import statistics
import subprocess
import tempfile
import time

from fs_ablate import build
from fs import ROOT, loopback, mounted


def sample(fn, count):
    times = []
    for i in range(count):
        start = time.perf_counter_ns()
        fn(i)
        times.append((time.perf_counter_ns() - start) / 1e6)
    return dict(n=count, p50_ms=statistics.median(times), p95_ms=sorted(times)[(95 * count - 1) // 100])


def run(args, home, mock):
    names = [f'file-{i:04}' for i in range(1000)]
    data = bytes(range(256)) * 4
    mock.put('wide', 'wide', ROOT, None)
    for name in names:
        mock.put(name, name, 'wide', data)
    result = {}
    with mounted(args, home, mock) as (mnt, _):
        wide = mnt / 'wide'

        def listing(_):
            assert os.listdir(wide) == names

        def read(i):
            assert (wide / names[i]).read_bytes() == data

        def stats(_):
            for entry in wide.iterdir():
                assert entry.stat().st_size == len(data)

        def ls(_):
            out = subprocess.check_output(['ls', '-1U', '--color=never'], cwd=wide)
            assert out.splitlines() == encoded

        def long_ls(_):
            out = subprocess.check_output(['ls', '-lnU', '--color=never'], cwd=wide)
            assert len(out.splitlines()) == len(names) + 1

        encoded = [name.encode() for name in names]
        result['first_list'] = sample(listing, 1)
        before = mock.calls.copy()
        assert not before['media']
        result['list'] = sample(listing, 100)
        result['first_stat_tree'] = sample(stats, 1)
        result['stat_tree'] = sample(stats, 20)
        result['ls'] = sample(ls, 20)
        result['ls_long'] = sample(long_ls, 20)
        time.sleep(1.1)
        result['ls_long_after_idle'] = sample(long_ls, 1)
        assert before == mock.calls
        result['cold_open'] = sample(read, 64)
        assert mock.calls['media'] == 64
        before = mock.calls.copy()
        result['warm_open'] = sample(read, 64)
        assert before == mock.calls
        check_mutations(mnt, wide, names, data)
    mock.offline = True
    with mounted(args, home, mock) as (mnt, _):
        wide = mnt / 'wide'
        listing(0)
        for i in range(64):
            read(i)
        assert before == mock.calls
    return result


def check_mutations(mnt, wide, names, data):
    # Reuse both listings across create, cross-directory moves and removal.
    tmp = mnt / '__pycache__'
    tmp.mkdir()
    probe = tmp / '.attrs.swp'
    probe.write_bytes(data)
    assert probe.stat().st_size == len(data)
    probe.chmod(0o640)
    os.utime(probe, (1234567890, 1234567890))
    st = probe.stat()
    assert st.st_mode & 0o777 == 0o640 and st.st_mtime == 1234567890
    os.truncate(probe, 3)
    assert probe.stat().st_size == 3 and probe.read_bytes() == data[:3]
    payload = data * 129 + b'end'
    probe.write_bytes(payload)
    with probe.open('rb') as old:
        probe.unlink()
        os.posix_fadvise(old.fileno(), 0, 0, os.POSIX_FADV_DONTNEED)
        old.seek(7)
        assert old.read() == payload[7:] and old.read() == b''
    for _ in range(8):
        src, dst = tmp / 'src', wide / 'zzz.o'
        src.touch()
        assert os.listdir(tmp) == ['src']
        fd = os.open(wide, os.O_RDONLY | os.O_DIRECTORY)
        try:
            src.rename(dst)
            assert os.listdir(fd) == names + ['zzz.o']
        finally:
            os.close(fd)
        assert os.listdir(wide) == names + ['zzz.o'] and not os.listdir(tmp)
        fd = os.open(wide, os.O_RDONLY | os.O_DIRECTORY)
        try:
            assert os.listdir(fd) == names + ['zzz.o']
            dst.unlink()
            os.lseek(fd, 0, os.SEEK_SET)
            assert os.listdir(fd) == names
        finally:
            os.close(fd)
        assert os.listdir(wide) == names


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('binary', type=Path)
    parser.add_argument('--ablate', action='store_true')
    parser.add_argument('output', type=Path)
    args = parser.parse_args()
    if not __debug__ or args.output.exists():
        parser.error('assertions required; output must be new')
    results = {}
    variants = ['normal']
    if args.ablate:
        variants += ['local', 'no_dir_cache', 'no_inline_fill', 'xattr_probes', 'short_attrs']
    args.binary = args.binary.resolve()
    for variant in variants:
        with tempfile.TemporaryDirectory(dir=Path.home(), prefix='pair-kernel-') as name:
            if variant != 'normal':
                args.binary = build(Path(name), variant)
            with loopback() as mock:
                result = run(args, Path(name), mock)
        results[variant] = result
        print(variant, result, flush=True)
    with args.output.open('x') as out:
        print(json.dumps(results, indent=2), file=out)
