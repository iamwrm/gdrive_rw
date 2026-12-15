# Tests and benchmarks

Run from `drivepair-go/` on Linux. The local tests use simulated Drive responses and need no Google account.

```sh
go mod verify
go vet ./...
go test ./...
go test -race ./...
go test -run '^$' -bench BenchmarkCleanScan
python3 bench/worktree.py /tmp
```

The race detector needs a C compiler. `worktree.py` creates and removes a temporary project. Never run it inside a live mount or synced folder. To exercise the kernel mount with `/dev/fuse` and `fusermount3`:

```sh
DRIVEPAIR_FUSE_TEST=1 go test -count=1 -run '^TestKernel' .
```

## Simulated Drive, real FUSE

```sh
DRIVEPAIR_BENCH_HOST=your-ssh-alias sh bench/fs-ec2.sh
```

Use a trusted Linux x86-64 host with `~/.drivepair/`, ext4, FUSE 3 and Python 3.11+. Run from a clean checkout: the script sends all top-level `*.go` files, including untracked ones, plus module files and selected scripts. It leaves the report and test directories under `~/.drivepair/bench/` on the host. The default run uses a loopback server, not Google.

In one [10-file removal run](results/pair-fs-auto-ec2.json) with an artificial 507 ms base delay, `mount` took 22.79 s. `fs --my-drive` returned in 10.4 ms and finished in 3.17 s. An edit returned in 1.24 ms but took 4.22 s to finish, versus 1.55 s for `mount`. Completion times include foreground time. The delays and quotas are model inputs, not Google measurements.

Other recorded runs: [pinning and concurrent writes](results/pair-fs-tune-ec2.json), [directory caching](results/pair-fs-cache-ec2.json), [journal recovery](results/pair-fs-wal-ec2.json) and [cost by feature](results/pair-fs-ablation-ec2.json). These describe the tested builds, not the current checkout.

## Live Drive tests

**These commands modify Drive.** Use a disposable account with write access. The scripts create test folders and attempt to move them to Trash afterward. Verify cleanup if interrupted. Adding `--create-disposable-drive-folder` to `fs-ec2.sh` also runs a live test using the server's credentials.

```sh
go build -o drivepair .
python3 bench/live.py ./drivepair --create-disposable-drive-folder --restart
go build -tags drivepairbench -o /tmp/drivepair-traced .
python3 bench/compare.py /tmp/drivepair-traced --create-disposable-drive-folder --workspace-only
```

### 工作区实测：本地保存与云端确认

东京 EC2 上的两次独立测试，使用真实 Google Drive 和合成项目。云端耗时从开始写入算起，已包含前台时间。

| 操作 | [V2](results/compare.json) 前台 / 云端 | [V3](results/workspace-v3-api.json) 前台 / 云端 |
| --- | --- | --- |
| 10 次 4 KiB 覆写并同步 | 17.2 ms / 5.983 s | 20.4 ms / 3.232 s |
| 新建 64 MiB 文件 | 76.9 ms / 8.142 s | 89.4 ms / 5.293 s |
