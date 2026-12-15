# Local-first My Drive (Linux x86-64, experimental)

## Local sync history

```sh
drivepair history                  # last 50 matches, oldest first
drivepair history -n 200 --push
drivepair history --pull --since 24h
drivepair history --failed
drivepair history -n 0 -f          # follow new events only
```

The updated My Drive mount records events from installation onward, not
past activity or the activity of other clients. No extra Drive requests.
Times are local to the CLI. Paths are quoted relative to the mount.
PUSH covers CREATE, UPDATE, MKDIR, RENAME, MOVE and TRASH. OK means a
Drive acknowledgement or a confirmed earlier result, not just a local save.
PULL includes verified cold downloads (including pin), REFRESH replacements
and METADATA changes without a download. Cache hits are not events.
Sizes describe file versions, not network traffic. Non-OK attempts include
CONFLICT, BUSY, RETRY and FAILED; use `fs --my-drive --status` for current
pending work. A later success does not erase a failed attempt.

The local-only command also works unmounted. It reads two generations of
`~/.drivepair/fs-auto-v1/history.jsonl` (4 MiB each, mode 0600). Names,
sizes and times are **not encrypted**. No file contents, credentials or
raw errors are logged. This is best-effort diagnostic history, not a recovery
journal: a crash, disk error or rotation can lose events. No output means
no matching recorded events. Following reads local files, not Drive.

## Manual file refresh

Run `drivepair refresh` for `~/DriveRW`, or `drivepair refresh MOUNT_ROOT`.
Both the CLI and the running My Drive mount need refresh support.
There is no polling. Each invocation lists the parents of known ordinary files
and checks their Drive IDs, versions and checksums. Changed cached or pinned
files are downloaded and verified before the old copy is retired. Uncached
files remain lazy. Reopen files after refreshing.

This is not namespace synchronization: it does not import new names or
apply remote deletions, moves or replacements with different IDs.
Close editors and check for zero pending writes first. A nonzero exit can
mean a partial refresh: busy or ambiguous files are not overwritten;
previous successful updates remain durable. Retry after resolving conflicts.


This is a separate opt-in mode, **not** an upgrade of the running `mount`, V4 pins, or the [exclusive subfolder prototype](FS.md). No new service, login script or automatic install. The EC2 tests used a loopback Drive simulator and real Linux FUSE, not a live account. Start with a dedicated disposable account. This mode can change and trash remote objects. Do not run multiple writers, overlap workspaces or point a bulk scanner at it.

**Latest measurements:** [EC2 tuning and ablations](TUNING.md). The table below records the original implementation. The tuned build overlaps up to 16 cold pin requests and wakes the publisher early for metadata changes, without changing the write-back durability policy.

## Use

Use a new source build, Go 1.24+, FUSE 3, a private state directory and write-enabled server-local credentials. Keep the same account and credential file. Stop the earlier whole-Drive mount cleanly before starting; the two use the same exclusive `go.lock`. Choose an empty mountpoint outside `~/.drivepair`, not V4's `~/Drive`.

```sh
mkdir -m 700 ~/DriveAuto
./drivepair fs --my-drive --write-back --cache-mib 2048 ~/DriveAuto
# In a second shell, using the same build:
BIN="$PWD/drivepair" # from the build directory
cd ~/DriveAuto
ls
# Optional, on an existing subdirectory:
"$BIN" pin ~/DriveAuto/Example
"$BIN" fs --my-drive --status
"$BIN" unpin ~/DriveAuto/Example
```

No per-directory registration is required. Use `cd ~` and close all handles in every shell before `fusermount3 -u ~/DriveAuto`. Unmount is **not** a cloud drain. Check status after closing writers and verify critical data on Drive before switching clients. Zero pending means no outstanding journaled work, not a continuous cloud audit.

## What is automatic

* First mount resolves the real My Drive root ID. Directory lookup/listing fetches and journals one directory at a time, not its descendants. An ordinary file is fetched in full on the first open and verified by size and MD5. Concurrent opens share the transfer. Cold misses can still block or fail offline. Kernel and daemon cache hits need no API calls.
* No bidirectional change feed: this is a **single-writer local view**. Discovered metadata persists across remounts; the kernel TTL does not refresh it from Google. Remote additions and edits by another client don't automatically appear. Do not use it as a multi-device sync engine. Unsupported native Google documents, shortcuts and duplicate names aren't usable as regular files.
* Local creates, edits, atomic saves, moves and removals are journaled. File fsync and writable close are local durability barriers. The strict policy is mandatory; `--buffered` is rejected here. A publisher runs automatically (2 s debounce on file content by default). Newly created local scratch names, including dot-prefixed Vim `.sw?` files, `*.swp`, `*~` and existing ignore patterns such as `.git`, `.env` and `.venv`, stay local. Pre-existing remote files stay visible, including old swap files: deleting one really requests Trash. Renaming a private local file to a nonignored name opts it into publication.
* `rm` and `rmdir` queue **Trash**, never permanent DELETE. An empty directory is checked locally and again on Drive. `rm -r` can trash an entire tree. There is no grace period or automatic rollback. Moving a published file or folder preserves its ID and doesn't download the file. Overwriting a destination with another published object is refused. A local unpublished file replacing a file retains the destination's remote identity. Unconfirmed uploads and pending moves into a directory can make a conflicting operation return EBUSY; retry after the queue settles.
* The namespace delta and queued operation share a checksummed WAL record. The single publisher preserves order per Drive ID, waits for new parent IDs, and can send up to four independent file trash operations concurrently. Acks update the next queued baseline or the live slot. On a lost reply it checks the exact ID, location and content before retrying. Moves check the destination name, and move/trash PATCH uses If-Match when an ETag is available. Detected content mismatches stay pending. Uploads check the baseline before writing but are not atomic compare-and-swap. Drive has no cross-object transaction: an external writer can still race these checks. Don't reset state to resolve a conflict.
* Quota responses (429 and the rate-limit reasons on 403) and transient failures leave work queued. The publisher pauses with exponential backoff, jitter and Retry-After support. Per-operation retry deadlines survive restart. An ordinary permission error is not a quota signal. Foreground misses and explicit pin requests can still return an error; retry later.

## Pinning and recovery

`pin` is optional. It records a durable subtree retention rule, walks the directory through the daemon, and waits for the supported files in that local view to be cached. A second pin reuses cached data. For safety, pinning the entire mount root is refused. Cold work runs in batches of up to 16 sharing the My Drive HTTP slots. This can increase burst quota and disk demand. The CLI checks the open directory's mount ID before issuing the private FUSE command. This doesn't write sidecar files on Drive. A nested pin remains effective if its parent is unpinned.

Interrupted, out-of-space or unsupported subtrees can be partially pinned. Check `--status` for `pin-incomplete` and re-run pin; only a successful pin confirms the current tree. Re-pin after moving cold entries into a pinned directory. `unpin` removes protection, not files. LRU eviction applies only to closed, clean, unpinned payloads. Pins, dirty data, local scratch files, metadata and staging can exceed the cache budget. Keep space free.

State is unencrypted at `~/.drivepair/fs-auto-v1`. Keep the **whole directory**, including the selected WAL and data files. Existing `fs-v1/ID` checkpoints are never imported as deletion intent. An account binding derived from the credential file prevents silently replaying work after that file changes; even reformatting the file changes the binding. If the binding changes, stop and preserve both the state and original account configuration. Credentials are not copied into the journal. Status works offline with the same local credential file.

## EC2 tests

[Recorded results](bench/results/pair-fs-auto-ec2.json). From the workstation, `DRIVEPAIR_BENCH_HOST=your-ssh-alias sh bench/fs-ec2.sh` transfers selected source to a private Linux x86-64 EC2 workspace. No live writes by default. To repeat only these tests from that isolated EC2 source directory:

```sh
go build -o "$root/drivepair" .
go test -c -o "$root/pair.test" .
python3 bench/fs_auto.py "$root/pair.test" "$root/auto-new.json" --files 10 --target-s 24
```

The control is the previous synchronous writer in a test-only mount with the same 15 s TTL, 256 MiB staging cap and 512 MiB block cache as the EC2 mount. The control and both new variants use the same simulated objects and commands for the comparisons. The new modes use their own 60 s kernel TTL, strict journal, 32 MiB clean cache (0 for the pin eviction test) and 2 s debounce. `serial` limits background trash to one request chain; `auto` permits four. The shell expands `rm -- .test.md.sw*` after warming the directory. The files are distinct pre-existing remote swap files; removing newly created private swaps needs no remote call. Save is an equal-length edit of an existing cached file with close, not a new upload. Timings include FUSE and local storage. For the new modes, total time is measured from command start through observed mock completion and local acknowledgement, not added to foreground time. It includes the 200 ms publisher tick and polling when applicable.

**Assumptions, not Google telemetry.** One pair of shell prompts about 24 seconds apart doesn't tell us the file count, typing time, quotas or network latency. Ten files is an explicit scenario. The simulator counts the old API calls, assigns relative service times (GET 0.75, list 1.2, PATCH/POST 1.3, media/PUT 1.0), and uses one delayed pilot to adjust for extra lookups after cache expiry. It then reruns the control and new variants at the same fitted delays. Also test a zero-delay loopback and a 100 ms base delay. Requests can overlap. These deterministic profiles don't model Internet jitter or large-object bandwidth.

The token bucket approximates [Drive quota units](https://developers.google.com/workspace/drive/api/guides/quotas) for one user: 325,000 units/min, GET metadata 5, list 100, media 200, update/create 50. A resumable PUT models transfer time but not a second logical update. This is a scenario, not a measurement of the account's assigned quota, project-wide contention or Google's exact enforcement algorithm. Separate stress tests start with 5 units remaining at 3,000 units/min and return 403 or 429 with Retry-After. No assumption that the original delay was quota throttling.

### EC2 results, 2026-12-15

Linux 6.12.118 x86-64, ext4, 2 vCPU, Go 1.27.5, real FUSE with mock Drive. Reported-delay profile, 10 files. Numbers are **individual scenario runs**, not percentiles.

| Operation | Synchronous foreground | New foreground | New through cloud ack | Model units old → new |
|---|---:|---:|---:|---:|
| First listing of a subdirectory | 1.221 s | 1.223 s | — | 200 → 200 |
| Cached listing | 0.167 ms | 0.077 ms | — | 0 → 0 |
| Cold small read | 891 ms | 510 ms | — | 205 → 200 |
| Shell wildcard rm | 22.788 s | 10.41 ms | 3.173 s | 2000 → 550 |
| Rename | 3.026 s | 1.06 ms | 1.711 s | 265 → 155 |
| Edit + close | 1.555 s | 1.24 ms | 4.216 s | 55 → 160 |

The 24 s input is a calibration target, not a measured Google request. Fitted base delay: 507 ms. Old rm made 20 GET, 14 list and 10 PATCH calls. New rm made 10 GET and 10 PATCH calls and did not wait for them before returning. That is 44 → 20 requests and 72.5% fewer modeled units. The foreground ratio was ~2,189×, but the end-to-end ratio was ~7.18×. Cloud completion with **serial** background trash took 10.490 s vs 3.173 s with four independent operations in flight. In the 100 ms base profile, old/new rm foreground was 4.049 s / 9.86 ms; new cloud completion 717 ms. Without injected delay it was 20.33 / 6.48 ms, with a 212 ms background drain. A second run at the same delay in reverse order (auto, legacy) measured 6.64 ms foreground / 3.170 s total for auto and 22.788 s foreground for legacy.

The single save traded a faster local close for **slower cloud confirmation and more quota units** (debounce, ancestor and name/conflict checks). First directory discovery still pays network latency. Pinning a folder with one 4 MiB payload took 1.140 s; offline read took 2.29 ms with no API calls. The throttled 429 and 403 probes returned locally in under 1 ms and drained in 4.22 s and 3.62 s respectively, including Retry-After and jitter.

Module verification, vet, unit and race tests, normal and race kernel tests covered zero-budget pinning, failed pin/resume, unpin eviction, offline edits, journal rollover, SIGKILL replay, lost acknowledgements, atomic replacement, local swap and a conflicting remote edit. The original subfolder and kernel cache suites were also checked. No real user data was read or changed by these tests.

The production `pair*linux.go` files grew from 1,815 to 2,360 lines (including comments and blank lines, excluding tests). This change does not meet a 50% source reduction or a general 10× speedup.
