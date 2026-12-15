#!/usr/bin/env python3
"""Measure foreground latency. Only run writes in a disposable local subtree."""
import argparse
import json
import math
import os
from pathlib import Path
import shutil
import signal
import statistics
import subprocess
import tempfile
import time


def run(root, rounds, files):
    results = {}

    def bench(name, fn, count=rounds):
        samples = []
        for i in range(count):
            start = time.perf_counter_ns()
            fn(i)
            samples.append((time.perf_counter_ns() - start) / 1e6)
        results[name] = dict(n=count, p50_ms=round(statistics.median(samples), 3),
                             p95_ms=round(sorted(samples)[math.ceil(.95 * count) - 1], 3))

    def command(*args):
        # wait(timeout=...) polls with exponential sleeps on some Python versions,
        # rounding sub-50 ms compiler/editor measurements up to polling buckets.
        def timeout(*_):
            raise TimeoutError(args[0])
        original = signal.signal(signal.SIGALRM, timeout)
        signal.alarm(60)
        try:
            subprocess.run(args, cwd=root, check=True, stdin=subprocess.DEVNULL,
                           stdout=subprocess.DEVNULL)
        finally:
            signal.alarm(0)
            signal.signal(signal.SIGALRM, original)

    paths = []
    for group, ext, content in [('cpp', 'hpp', '#pragma once\n'), ('python', 'py', 'value = 42\n'),
                                ('latex', 'tex', 'Sample paragraph.\n')]:
        (root / group).mkdir()
        for i in range(files):
            p = root / group / f'unit{i}.{ext}'
            p.write_text(content * 8)
            paths.append(p)
    (root / 'cpp/main.cpp').write_text(''.join(f'#include "unit{i}.hpp"\n' for i in range(files)) + 'int main() {}\n')
    (root / 'latex/main.tex').write_text('\\documentclass{article}\n\\begin{document}\n' + ''.join(
        f'\\input{{latex/unit{i}.tex}}\n' for i in range(files)) + '\\end{document}\n')
    target = root / 'notes.txt'
    target.write_text('first line\n')
    payload = b'x' * 4095 + b'\n'

    def save(i):
        temp = root / 'save.tmp'
        with temp.open('wb') as f:
            f.write(payload)
            f.flush()
            os.fsync(f.fileno())
        temp.replace(target)
        assert target.read_bytes() == payload

    def swap(i):
        p = root / '.notes.txt.swp'
        with p.open('xb') as f:
            for j in range(8):
                f.seek((j % 3) * 4096)
                f.write(payload)
                f.flush()
                assert os.fstat(f.fileno()).st_ino == p.stat().st_ino
            os.fsync(f.fileno())
        p.unlink()

    def vim(i):
        command('vim', '-Nu', 'NONE', '-i', 'NONE', '-es', 'notes.txt',
                '-c', 'set directory=. swapfile updatecount=1', '-c', 'call setline(1,"edited")',
                '-c', 'preserve', '-c', 'if !filereadable(swapname("%")) | cquit | endif', '-c', 'wq')
        assert target.read_text() == 'edited\n' and not list(root.glob('.notes.txt.sw?'))

    def artifacts(i):
        for suffix in ['aux', 'log', 'toc', 'out', 'fls', 'fdb_latexmk', 'synctex.gz']:
            (root / f'main.{suffix}').write_bytes(payload)
        (root / 'latex/main.tex').read_bytes()
        for p in (root / 'latex').glob('unit*.tex'):
            p.read_bytes()

    def churn(i):
        with tempfile.TemporaryDirectory(dir=root) as tmp:
            for j in range(32):
                (Path(tmp) / str(j)).write_bytes(payload)

    bench('list_stat_tree', lambda i: [p.stat() for p in root.glob('*/*')])
    bench('read_tree', lambda i: [p.read_bytes() for p in paths])
    bench('fsync_replace_read', save)
    bench('swap_random_write_stat_unlink', swap)
    bench('create_remove_32', churn)
    bench('latex_inputs_and_artifacts', artifacts)
    for name, binary, operation in [
        ('vim_edit', 'vim', vim),
        ('cpp_compile', 'g++', lambda i: command('g++', '-c', 'cpp/main.cpp', '-o', 'main.o')),
        ('python_compile', 'python3', lambda i: command('python3', '-m', 'compileall', '-qf', 'python')),
        ('latex_compile', 'pdflatex', lambda i: command('pdflatex', '-halt-on-error', '-interaction=batchmode', 'latex/main.tex')),
    ]:
        if shutil.which(binary):
            bench(name, operation, rounds)
        else:
            results[name] = 'skipped: ' + binary + ' unavailable'
    return results


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('directory', type=Path)
    parser.add_argument('--rounds', type=int, default=20)
    parser.add_argument('--files', type=int, default=50, help='files per language')
    args = parser.parse_args()
    if min(args.rounds, args.files) < 1:
        parser.error('rounds and files must be positive')
    with tempfile.TemporaryDirectory(dir=args.directory, prefix='.drivepair-bench-') as tmp:
        print(json.dumps(run(Path(tmp), args.rounds, args.files), indent=2))
