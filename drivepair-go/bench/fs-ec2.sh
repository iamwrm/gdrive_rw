#!/bin/sh
# Run from drivepair-go/. Only named source files cross SSH, never credentials.
set -eu
case ${1-} in
  '') live=0 ;;
  --create-disposable-drive-folder) live=1 ;;
  *) echo 'usage: sh bench/fs-ec2.sh [--create-disposable-drive-folder]' >&2; exit 2 ;;
esac
host=${DRIVEPAIR_BENCH_HOST:?set DRIVEPAIR_BENCH_HOST to your trusted Linux SSH host}
case "$host" in -*) echo "Invalid SSH host" >&2; exit 2 ;; esac
remote() { ssh -o BatchMode=yes -o ConnectTimeout=15 -o ServerAliveInterval=15 -o ServerAliveCountMax=3 "$host" "$@"; }
run=$(remote 'set -eu; umask 077; cd "$HOME/.drivepair"; mkdir -p bench; cd bench; mktemp -d fs-XXXXXXXXXXXX')
case $run in fs-????????????) ;; *) exit 1 ;; esac
case $run in *[!A-Za-z0-9-]*) exit 1 ;; esac
echo "EC2 run: ~/.drivepair/bench/$run"
COPYFILE_DISABLE=1 tar -cf - ./*.go go.mod go.sum bench/fs.py bench/fs_live.py bench/fs_ablate.py bench/fs_cache.py bench/fs_auto.py bench/fs_tune.py bench/worktree.py |
    remote "set -eu; umask 077; cd ~/.drivepair/bench/$run; mkdir src; cd src; tar -xf -"
remote "cd ~/.drivepair/bench/$run && exec timeout -k 20s 30m bash -s -- $live" <<'REMOTE'
set -euo pipefail
umask 077
root=$PWD
auth=$HOME/.drivepair/auth.json
mkdir home tmp
export HOME=$root/home TMPDIR=$root/tmp GOCACHE=$root/gocache GOPATH=$root/gopath GOTOOLCHAIN=local GOENV=off
export GOMODCACHE=$root/gopath/pkg/mod GOTMPDIR=$root/tmp
export PATH=/usr/local/go/bin:$PATH
unset DRIVEPAIR_FUSE_TEST DRIVEPAIR_PAIR_MOCK PYTHONOPTIMIZE
cleanup() {
    for m in "$HOME"/pair-kernel-*/mnt "$HOME"/pair-live-*/mnt; do
        if grep -Fq " $m " /proc/self/mountinfo; then timeout 8s fusermount3 -u "$m" || true; fi
    done
}
trap cleanup EXIT
exec > >(tee "$root/report.txt") 2>&1
uname -srmo
test "$(uname -sm)" = "Linux x86_64"
nproc
df -hT .
test -c /dev/fuse && test -w /dev/fuse
command -v fusermount3
if ! go version 2>/dev/null | grep -Eq 'go1\.(2[4-9]|[3-9][0-9])\.'; then
    timeout 240s python3 - <<'PY'
import hashlib, json, shutil, urllib.request
with urllib.request.urlopen('https://go.dev/dl/?mode=json', timeout=30) as r:
    releases = json.load(r)
file = next(f for r in releases if r['stable'] for f in r['files']
            if f['kind'] == 'archive' and f['os'] == 'linux' and f['arch'] == 'amd64')
with urllib.request.urlopen('https://go.dev/dl/' + file['filename'], timeout=90) as r, open('go.tar.gz', 'xb') as dst:
    shutil.copyfileobj(r, dst)
with open('go.tar.gz', 'rb') as src:
    if hashlib.file_digest(src, 'sha256').hexdigest() != file['sha256']:
        raise RuntimeError('Go archive digest mismatch')
PY
    tar -xzf go.tar.gz
    export PATH=$root/go/bin:$PATH
fi
cd src
go version
timeout 180s go mod download
timeout 60s go mod verify
gofmt -d pair*linux*.go
timeout 240s go build -o "$root/drivepair" .
timeout 120s go vet ./...
timeout 180s go test -timeout 100s ./...
if command -v gcc >/dev/null; then
    timeout 300s go test -race -timeout 150s ./...
    timeout 180s go test -race -c -o "$root/race.test" .
    timeout -k 10s 240s python3 bench/fs.py "$root/race.test" --verify-only --crash-rounds 3 --json "$root/race.json"
    timeout -k 10s 180s python3 bench/fs_auto.py "$root/race.test" "$root/race-auto.json" --verify-only
else
    echo 'SKIPPED race: no gcc'
fi
timeout 120s go test -c -o "$root/pair.test" .
timeout -k 10s 360s python3 bench/fs.py "$root/pair.test" --rounds 20 --files 50 --json "$root/full.json"
timeout -k 10s 240s python3 bench/fs.py "$root/pair.test" --verify-only --crash-rounds 12 --json "$root/crash.json"
timeout -k 10s 360s python3 bench/fs.py "$root/pair.test" --buffered --rounds 20 --files 50 --crash-rounds 3 --json "$root/buffered.json"
timeout -k 10s 240s python3 bench/fs_ablate.py "$root/ablation.json"
timeout -k 10s 180s python3 bench/fs_cache.py "$root/pair.test" "$root/cache.json" --ablate
timeout -k 10s 480s python3 bench/fs_auto.py "$root/pair.test" "$root/auto.json"
timeout -k 10s 240s python3 bench/fs_tune.py "$root/pair.test" "$root/tune.json" --ablate
if [ "$1" = 1 ]; then
    # Cleanup belongs to the live runner. Do not kill it on a short benchmark deadline.
    timeout -k 90s 300s python3 bench/fs_live.py "$root/drivepair" "$auth" --create-disposable-drive-folder
fi
REMOTE
