# `drivepair fs` — experimental local-first Linux mount

This page describes `fs --folder ID` only. For the separate **whole-Drive** mode, see [AUTO.md](AUTO.md). Its queue can move and trash remote objects; the retention rules below do **not** apply to it.

**EC2-tested prototype, not a release.** No production installation, service, auto-mount, or integration with workspace/V4 pins. This takes the FUSE path because an ordinary Linux `open` on a missing local file cannot otherwise trigger an unprivileged transparent download. It does not use the legacy `mount` writer.

## Scope and use

Use only a fresh, disposable, exclusively owned My Drive subfolder and a new empty mountpoint. Never use an existing project, a shared tree, a folder another writer can modify, `~/Drive`, or a folder served by V3/V4. Do not put either mount or state within the other. Target: Linux x86-64, FUSE 3, a source build with Go 1.24+, and write-enabled DrivePair credentials. No `allow_other`; mount options include `default_permissions,nosuid,nodev,noexec`.

```sh
# In an isolated test HOME with its own .drivepair/auth.json on the host:
mkdir -m 700 "$HOME/test-mnt"
./drivepair fs --folder NEW_TEST_FOLDER_ID --write-back "$HOME/test-mnt"
# Another terminal in that same test environment:
cd "$HOME/test-mnt" && ls -la
# ... edit ordinary files ...
cd "$HOME"
/path/to/drivepair fs --folder NEW_TEST_FOLDER_ID --status
fusermount3 -u "$HOME/test-mnt"
```

`--folder` (not `root`) and `--write-back` are mandatory to mount. `--status` is offline and does not start a worker. Ctrl+C or external unmount stops the worker; this is **not** a drain. Remount with the same ID, HOME and account to resume. Check zero pending *after* closing writers, then verify Drive independently before handoff. No other process may use that folder. The lock excludes another instance using the same state only.

## Contract

* First mount verifies the root by ID. First lookup or listing per directory pages through **that directory**, not descendants. Subsequent opens consult pinned local metadata, including on offline restart. A cold ordinary file is fetched whole at open, verified by size and MD5, synced, then published. Concurrent opens share the fetch. `O_TRUNC` can skip the fetch. Cold reads/listings can block or fail offline. No placeholder returns fabricated zero-filled contents. A remote mismatch on a cold fetch fails closed.
* On the single-writer mount Linux caches directory contents, with one-minute timeouts for names and attributes. This is not a remote refresh interval. The directory handle snapshots names on first read and rewind, not on open. No xattrs are implemented; Linux can cache that fact rather than querying every entry. External reads can use go-fuse splice with pread fallback.
* State is private but **unencrypted** at `~/.drivepair/fs-v1/ID/`. File data lives in the local journal/checkpoint or backing files. By default, successful file fsync and writable flush are local durability barriers, **not uploads**. By default namespace changes commit durably before returning. See [Choosing durability](#choosing-durability) for the explicit opt-in alternative. A plain write without close/fsync is not a power-loss guarantee. See [Storage and recovery](#storage-and-recovery) for the one-way format upgrade and failure policy.
* Stable inode numbers and separate path records keep old open fds valid on unlink/replacement. Replacing `doc` with a temporary file targets the acknowledged Drive ID for `doc`. `mkdir`, ordinary files, local mode and mtime, truncate, concurrent handles, unlink, rmdir of empty directories and regular-file rename are implemented. A cold source file must be fetched before renaming it. The mount **does not delete or trash Drive data**: unlink hides the remote path in this state; moving a file publishes a copy at its destination, retaining the source on Drive. A request already in flight may finish after unlink. Recreating a regular file at a retained path is an update of that path. Published or reserved directory renames, replacing directories, and reusing retained directory names are refused. Unpublished local directories can move within one ignore policy. A local delete or replacement intentionally discards that local entry, even if not uploaded; this is not versioned backup.
* V3 ignored names (including hidden Vim `.sw?`, `~`, `.git`, `.env`, `.o` and `__pycache__`) and an optional extra basename (set at build time with `-ldflags "-X main.pairExcludedName=Example"`) are excluded from remote listings and are **local-only** when created. Renaming a file into an included path opts that file into upload. This is not a secret scanner or a project boundary: arbitrary dotfiles, temporary files lasting beyond debounce and build outputs can upload. Do not select a subfolder inside an excluded tree by ID. Unsupported native Drive objects, duplicate/incompatible names, shortcuts, symlinks, hard links, special files, extended attributes, locking semantics for databases, and running binaries directly from the mount are outside scope.
* One worker debounces (`--debounce 2s` by default), snapshots a generation without holding the namespace mutex over network I/O, rechecks it before upload and only clears that generation. An open file quiet long enough can upload before close. Small snapshots use multipart; above 1 MiB use a private unlinked disk snapshot plus resumable initiation and one PUT. New objects use pre-generated Drive IDs. Reserved IDs and attempted hashes survive lost replies. Upload retries back off to one minute. `--status` reports errors, pending inode/parent/name and retained paths by count. A pending child waits for its parent to publish.
* Conflicts keep local bytes queued rather than silently adopting an unrelated same-name object. Preflight checks Drive IDs, parent/name, ancestor locations and acknowledged content; a lost upload reply can be reconciled by ID and digest. **Not transactional against concurrent Drive writers:** another client can race between check and upload; Google permits duplicate names. Metadata does not refresh or pull remote changes. For conflicts stop writing, preserve state, copy the local version out, inspect both versions independently and reconcile manually. Do not reset state as a way to resolve a conflict.
* `--cache-mib 2048` is a soft LRU budget for closed clean file payloads only. A busy uploader can delay trimming. Open, dirty and ignored files, metadata, snapshots and temporary/orphan files are extra; there is no dirty quota. Downloads and large snapshots use the existing 1 GiB free-space reserve. Keep ample space for local writes too. The cache limit is not a limit on total storage.

### Choosing durability

Leave `--buffered` **off** for the existing policy. Independent writers can now share a disk sync without weakening that policy: append under the writer lock, release it **only after** completing the mutation, and wait for the journal's durable offset to cover the request. A sync advances the offset only through records present **before** the syscall. Later writes require another sync. Rotation drains the old generation before closing it. A failed sync wakes all waiters with a sticky error. There is no deliberate group delay.

`--buffered` is an explicit alternative for rebuildable work. **Close, path truncate, create, rename or unlink alone may no longer survive host power loss.** Inline writes still go to the local WAL before returning, but the caller may return before fdatasync. Use file fsync for local bytes and fsync the parent directory after replacing a name. The worker also flushes at its next tick (200 ms nominal, not a deadline while publishing) and on orderly shutdown. `--status` is a queue view, not proof of local durability. Buffered records can be visible there before a barrier. Both modes keep clean-to-dirty intent, external blob flushes, WAL-before-blob-removal, attempted hashes before cloud writes, and the conflict checks. SIGKILL recovery from the kernel page cache is not power-loss testing.

## Storage and recovery

Keep the **entire** state directory. `index.json` alone is not current or sufficient for recovery. Use `fs --folder ID --status` (no network) rather than scraping the snapshot. First mount of a valid old single-index test state upgrades it in place, offline, **one way**. Back up that directory while stopped first. An old binary cannot open the new envelope. Do not reuse this experimental state across accounts.

* **One mutation, one record.** `pairlog_linux.go` journals changed inode values (without child maps), individual name slots, a removed inode if any, and the allocator high-water mark. A rename records both names, parent timestamps and the moved inode together. Queue transitions, reserved IDs, attempted hashes and acknowledgments use the same path. Update the delta whenever a new persistent field changes. Don't encode a whole directory for a single edit.
* **Local data.** `pairdata_linux.go` starts new files inline, including private scratch files. A non-nil byte slice, even empty, is authoritative. Updates make an immutable copy, append it to the WAL before returning, and can share the next local sync. In default mode a clean-to-dirty transition, path-only truncate, fsync, writable flush or namespace commit is a barrier. No timer substitutes for fsync. A worker pins immutable inline bytes; it forces the attempted hash and content before upload. A crash may recover a complete write even if the caller never got a reply.
* **Spill once.** Above 16 KiB per file or 4 MiB total inline payload, the old contents and their new backing path are synced before switching to `data/INODE`. Verified downloads use the same inline tier when they fit. Reserve the budget before releasing the locks and return it on failure. A small download needs only the WAL barrier, not a sync of its disposable staging file. Larger downloads and fills under pressure still use synced blobs. The first write to a clean external file forces dirty intent **before** changing its bytes. All open handles follow the same inode across spill; the last release closes its shared positional-I/O fd. A committed replacement or unlink can dispose of the old path, never a still-referenced backing file before commit. Recovery validates referenced blobs and gets their sizes from ext4.
* **Checkpoint protocol.** A fresh, synced 4 MiB `wal-*` is fully written before the checksummed format-2 snapshot names it. This avoids ext4 extent allocation on the steady-state fdatasync path. CRC32C records start on fresh 4 KiB boundaries; no update overwrites an earlier frame. On exhaustion (or a mutation too large to fit), checkpoint the current state with a new WAL via synced temporary file, rename and directory fsync, **then** retire the old WAL. Only the snapshot selects the generation. Reopen validates and replays the contiguous records, syncs the recovered log and directory before use and skips orphan inode numbers. Old bytes can remain in logs after eviction, truncate or unlink. This is not secure deletion.
* **Failure policy.** A write or sync failure in the journal fences further mutations and publishing. Stop, preserve the directory, and inspect it. A missing, truncated, out-of-order or checksum-invalid log, including an ambiguous torn tail, fails closed rather than guessing away a possibly acknowledged dirty record. There is no automated corruption repair. An unused generation or interrupted download/spill can consume extra space. Process SIGKILL is tested; host power failure and storage-controller behavior are not.
* **Concurrency.** `pair_linux.go` owns the in-memory index and locking. Mutations take writer then metadata mutex; the writer orders mutations and write-ahead barriers. Final reply barriers can overlap across writers. Hot lookups, opens, reads and stats don't take the writer. Release the metadata mutex over journal I/O and neither lock spans a Drive request. Status takes a shared directory lock against record writes and rotation. `pairfs_linux.go` maps kernel requests to these operations; `pairwrite_linux.go` runs the generation-checked publisher. No changes to the legacy mount or workspace queue format.

Remaining costs: hot reads still cross FUSE, many tiny writes can repeatedly log a small payload, and serial namespace operations in default mode still wait on individual durable commits. WAL rotation writes the whole discovered index, status replays the log, and the worker scans entries. Large projects, sustained parallel writers, and long-running cache pressure need more measurement. The inline limit caps live inline payload, **not** process RSS or disk usage.

## Bounded verification and benchmarks

Run from the local `drivepair-go/` directory, **not** from an existing mount:

```sh
export DRIVEPAIR_BENCH_HOST=your-ssh-alias
sh bench/fs-ec2.sh
# Separate explicit opt-in, repeats the mock suite before any live write:
sh bench/fs-ec2.sh --create-disposable-drive-folder
```

The runner uses the SSH destination from `DRIVEPAIR_BENCH_HOST`, a fresh private `~/.drivepair/bench/fs-XXXXXXXXXXXX/`, selected source files only, isolated HOME/TMPDIR/Go caches and, if needed, a privately extracted official Go archive checked against the published checksum. It leaves the run directory and `report.txt` for inspection. No credentials are transferred to the workstation. No package manager, systemd, firewall changes, production binary replacement or `~/Drive` operations. In the optional live phase only, a temporary symlink in an isolated HOME points to server-local auth. The runner creates a UUID-named folder with an app-property nonce, rechecks its ID, owner, name, parent and nonce, verifies an empty listing, create, replacement, Drive digest/ID and fresh-state read, then checks identity again before trashing only that folder. On an ambiguous identity/cleanup failure inspect the printed disposable name; no arbitrary cleanup by name.

* Build/vet/module verification, Go tests and race tests (if gcc is available) precede a test-only executable with a loopback mock endpoint. The production command exposes no custom endpoint. `bench/fs.py` mounts via the real kernel, checks lazy listings, coalesced reads, warm API deltas, concurrent handles, unlink, atomic replacement, offline retry, SIGKILL and offline recovery, a blocked upload overtaken by a new save, lost reply after a large upload, debounce and remote-content conflict. The lost-ack check also kills the server before retry. Separate crash loops kill it during multi-page private writes after log rotation, then check offline recovery of independent flush, fsync, rename, spill and unlink barriers.
* The benchmark verifies the native filesystem is ext4 and runs `bench/worktree.py` on native and mounted trees, 20 rounds and 50 files/language. It reports p50/p95 for tree stat/read, fsync+replace, swap, churn, LaTeX-like artifacts and available Vim (real swap/preserve), C++, Python and LaTeX tools. It records separate foreground and queue-drain wall times, mock requests by method, media/commit counts and bytes, `/proc` CPU, peak RSS and I/O. Mock latency is not Google latency. Timings include daemon activity; native runs first. Optional live timings measure foreground and observed queue completion for two saves, not a live full workload.

### Results ledger

#### Directory caching and small downloads — 2026-12-14

EC2, isolated benchmark directory. Linux 6.12.118 x86-64, 2 vCPUs, ext4, Go 1.27.5, real FUSE and loopback mock Drive only. [Results and source hashes](bench/results/pair-fs-cache-ec2.json). No deployment, production state, live requests or change to the v2 format or durability defaults.

**Browsing 1,000 names.** Medians in ms. “Before” is this round's original binary with the same timed probes; “after” includes the publisher. The three command rows include process startup and changing to the mounted working directory; the list API row does not. Names and sizes are checked, and timings exclude initial metadata discovery unless indicated.

| Operation | Before | After | Speedup |
|---|---:|---:|---:|
| First listing, including mock metadata (one observation) | 15.362 | 14.860 | — |
| Repeated `os.listdir` (100) | 2.157 | 0.133 | 16.2× |
| List and stat all names (20) | 4.474 | 2.127 | 2.1× |
| GNU `ls -1U` (20) | 3.370 | 0.951 | 3.5× |
| GNU `ls -lnU` (20) | 18.912 | 3.280 | 5.8× |
| `ls -lnU` after 1.1 s idle (one observation) | 21.221 | 4.465 | — |
| First open + read, 64 distinct 1 KiB files | 2.847 | 1.106 | 2.6× |
| Open + read the same 64 again | 0.070 | 0.062 | 1.1× |

**One change at a time.** With the publisher stopped, turning off Linux directory caching took repeated listing from 0.142 to 2.133 ms. Restoring per-file unsupported xattr queries took long listing from 3.284 to 16.794 ms. Restoring the one-second attribute TTL took the single post-idle long listing from 4.588 to 20.656 ms. Using blobs instead of inline fills took cold reads from 1.114 to 2.718 ms. This is local I/O, not an estimate of Google download latency. The probe saw no media requests while listing, one per cold file and **no API calls** on warm reads or offline remount.

**Correctness.** An eager snapshot at directory open could repopulate the cache with old names after a rename. The retained version snapshots on read and refreshes at offset zero. The new test keeps a directory fd across a rename and rewinds it after unlink; the old binary failed the rewind check, so the control used its original mount helper and omitted the new post-timing mutation checks. The suite also checks chmod, mtime, truncate, unaligned reads through an unlinked blob, failed checksum/retry, and offline reuse of all 64 files. A preliminary buffered race run hit a busy unmount during crash testing. The isolated connection was cleaned up; the harness now waits for a test-only ready marker after go-fuse startup rather than mount visibility alone. The cause wasn't conclusively isolated.

**Full worktree, unchanged driver (20 × 50).** Strict foreground: 7.569 → 7.094 s; matched repeat 7.495 → 6.892 s (1.07–1.09×). All four runs published 161 commits / 35,591 bytes. Tree stat medians halved (0.916 → 0.455 ms), but serial writes still pay individual barriers. Storage latency varied, so don't attribute the entire wall-time difference to caching. Opt-in buffered: 1.971 s, not a like-for-like durability comparison. With no publisher, strict took 6.994 s (1,774 / 3,256 saves/s with 16 / 48 writers); even the diagnostic without WAL records took 1.358 s and native ext4 took 0.962 s, versus a 0.757 s target. No pdflatex installed.

**Scope and checks.** Neither 10× overall nor 50% fewer production lines was achieved. Formatted `wc -l pair*linux.go`: 1,773 → 1,815. Cold fetch coordination and inline capacity checks are shared, but the lazy directory handle and safe inline fills add code. Build, vet, module verification, twice-run Go and race tests, the cache suite under race, 12 strict + 3 buffered crash rounds and 3 more per mode under race passed. No extra commits after lost acknowledgments; the conflict stayed pending. No run mounts remained.

Reproduce from the workstation with `sh bench/fs-ec2.sh` (executes on Linux x86-64 EC2). Inside an isolated EC2 run, from `src/`: `python3 bench/fs_cache.py "$root/pair.test" "$root/cache-new.json" --ablate`. The ablations are source overlays on disposable test binaries only. Use the original harness for older test binaries that do not signal readiness.

#### Group commit and ablations (previous round)

EC2, isolated benchmark directory, 2 vCPUs, Linux 6.12.118, ext4, Go 1.27.5. [Measurements and source hashes](bench/results/pair-fs-ablation-ec2.json). **Previous** is a fresh build of the WAL version at the start of this round, not the old full-JSON prototype. **Default** keeps durable namespace operations and writable close. **Buffered** changes those guarantees; do not compare its rename latency as if it were the same durability contract.

| 20 × 50 files/language, ms p50 / p95 | ext4 | Previous | Default | Buffered |
|---|---:|---:|---:|---:|
| Stat tree | 0.35 / 0.39 | 0.93 / 1.31 | 0.84 / 1.01 | 0.84 / 1.14 |
| Read 150 files | 0.56 / 0.58 | 5.52 / 7.47 | 5.52 / 7.94 | 5.47 / 7.62 |
| File fsync + replace + read | 2.54 / 2.90 | 3.08 / 3.35 | 3.15 / 3.48 | 1.41 / 1.82 |
| Swap writes/stat/unlink | 3.07 / 3.18 | 4.57 / 5.25 | 4.50 / 5.17 | 2.69 / 3.37 |
| Create/remove 32 | 0.60 / 0.71 | 117.40 / 139.30 | 117.02 / 139.33 | 6.47 / 26.32 |
| LaTeX-like artifacts | 0.92 / 0.98 | 16.27 / 16.87 | 16.19 / 16.80 | 3.47 / 17.09 |
| Vim edit | 7.72 / 8.13 | 17.82 / 29.71 | 17.65 / 32.29 | 7.35 / 8.44 |
| C++ compile | 8.44 / 9.00 | 13.70 / 14.01 | 14.06 / 15.51 | 11.25 / 15.57 |
| Python compileall | 26.59 / 27.18 | 178.90 / 189.50 | 178.43 / 185.96 | 59.12 / 80.58 |

* **Serial:** 7.457 → 7.534 s default, effectively flat (repeat 7.546 → 7.592). Buffered: 2.118 s, 3.52× faster than previous (repeat 2.172); create/remove improved 18.1×. Each default operation still has to wait for the disk when there are no concurrent callers. Compiler/editor time alone is substantial. No pdflatex was available.
* **Resources:** previous / default / buffered daemon CPU 1.14 / 1.12 / 0.67 s, peak RSS 23.49 / 23.41 / 23.37 MiB, write_bytes delta 66.09 / 66.13 / 65.81 MiB. The speedup comes from waiting less, not omitting WAL writes. Neither 10× across the whole workload nor 50% less code was achieved. Production `wc -l pair*linux.go` after gofmt: 1,797 → 1,773, excluding tests. The refactor shares fetch coordination, attachment, write/truncate intent and recovery logic; the group barrier and opt-in policy add code.
* **Cloud:** queue completion since start 7.465 / 7.543 / 2.706 s. Previous and default: 634 GET, 160 POST, 1 PATCH, 161 commits, 35,591 B. Buffered: 631 GET, 160 POST, 160 commits, 31,495 B; faster edits coalesced an intermediate 4 KiB notes version. The harness checks final mock notes bytes. The ten-save probe made one commit in each run. Its isolated previous/default foreground times varied (16/31 ms, repeat 30/30 ms); trust the 20-sample table over a single burst. Hot reads and listings issued zero calls. The default-only live probe measured create 2.25 ms local / 4.383 s cloud and replacement 3.46 ms / 5.109 s. Verified hashes, same file ID, cold remount and trash of only the new disposable folder.
* **Checks:** build, vet, module verification, twice-run unit and race suites, kernel tests with and without race instrumentation in both modes. Across the main verification runs: 12 default + 3 buffered kills during WAL traffic, plus 3 per mode under race. The buffered crash loop explicitly fsyncs the directory after replacement. Concurrent barrier tests cross rollover with 12 writers. Lost replies after killing the mock client caused no duplicate commits; external conflicts stayed pending. No test mounts or auth links remained.

**Ablation.** `bench/fs_ablate.py` uses throwaway Go test overlays with the publisher stopped, a fresh loopback mount per variant and the unchanged worktree driver. It asserts only the root metadata and list requests occur. The last two rows deliberately remove durability in test binaries **only** and cannot be selected on a production mount. Native is the same driver on ext4, not a filesystem with the same durability contract.

| No publisher | Serial seconds | 16 writers, saves/s | 48 writers, saves/s |
|---|---:|---:|---:|
| Native | 1.011 | 2,709 | 5,780 |
| Previous | 7.126 | 438 | 463 |
| Default | 7.112 | 1,879 | 3,103 |
| Buffered | 1.771 | 3,440 | 3,466 |
| Without WAL fdatasync | 1.626 | 3,122 | 4,115 |
| Without WAL records | 1.444 | 7,446 | 11,332 |

Parallel saves use independent subdirectories within **one** mount, 512-byte write + file fsync + close + replace, 16 × 32 or 48 × 20 operations. Throughput includes setup and final verification. Default throughput improved **4.29× / 6.70×**. At 48 writers median / p95 went from 99.72 / 117.90 ms to 10.09 / 29.75 ms. Buffered p95 was worse than default here (39.88 ms); journal rollover and contention are still visible. For the serial driver, even removing all journal records measured 1.444 s versus the requested 0.746 s target. Reaching that target would require changing the workload or environment, not simply tuning the journal.

Reproduce with `sh bench/fs-ec2.sh`. In the isolated runner environment the standalone diagnostic is `python3 bench/fs_ablate.py "$root/ablation-new.json"` from `src/`. For the control, run that same script by absolute path from the preserved `original/` source directory. Do not use diagnostic binaries on existing state. Raw controls, repeats and test logs remain in the EC2 workspace.

#### First WAL version (historical)

EC2, isolated benchmark directory, Linux 6.12.118 x86_64, 2 vCPUs, ext4, Go 1.27.5. **No deployment.** The [run data](bench/results/pair-fs-wal-ec2.json) include source hashes, fresh before/after controls, a repeat, intermediate runs, pprof summaries, race/crash checks and live timings. [Earlier prototype results](bench/results/pair-fs-ec2.json) remain unchanged.

**20 rounds × 50 files/language, ms, p50 / p95.** Native is the ext4 control from the after run. Before is the original local source rebuilt on the same host (`original/`, `before-clean.json`); after is `src/`, `full.json`. The workload driver was unchanged. No pdflatex installed; only the LaTeX-like operations ran.

| Workload | ext4 | Before | After | Median speedup |
|---|---:|---:|---:|---:|
| Stat tree | 0.354 / 0.387 | 0.821 / 22.646 | 0.822 / 0.950 | 1.00× |
| Read 150 files | 0.569 / 0.591 | 9.146 / 35.251 | 5.514 / 7.404 | 1.66× |
| fsync + replace + read | 2.854 / 2.988 | 27.715 / 36.429 | 3.033 / 3.162 | 9.14× |
| Swap writes/stat/unlink | 2.990 / 3.138 | 34.172 / 43.545 | 4.474 / 4.990 | 7.64× |
| Create/remove 32 | 0.608 / 0.668 | 562.948 / 740.589 | 120.328 / 140.522 | 4.68× |
| LaTeX-like inputs/artifacts | 0.929 / 1.004 | 37.837 / 40.640 | 16.132 / 16.480 | 2.35× |
| Vim edit | 7.798 / 8.306 | 99.103 / 103.507 | 17.512 / 30.978 | 5.66× |
| C++ compile | 8.564 / 9.353 | 29.351 / 30.569 | 13.614 / 14.609 | 2.16× |
| Python compileall | 26.917 / 27.172 | 917.711 / 927.840 | 177.169 / 192.096 | 5.18× |

* **Mixed run:** 37.351 → 7.528 s foreground (4.96×), 37.352 → 7.538 s through observed queue completion. Daemon CPU 4.18 → 1.08 s, write_bytes delta 356.49 → 66.14 MiB (−81%), peak RSS 21.47 → 23.28 MiB. A second after run took 7.553 s, 1.10 CPU seconds, 65.94 MiB writes and 21.36 MiB peak RSS. No consistent RSS win; the inline tier, WAL buffers and Go heap trade memory for fewer waits. Daemon counters exclude mock server, status subprocesses and tools. The after harness also kills and remounts after a lost reply **before** the workload, so process high-water marks have different histories.
* **Equal cloud work:** both runs made 634 GET, 160 POST, 1 PATCH; 161 commits and 35,591 uploaded bytes during the mixed workload. Jobs overlapped foreground execution. Four parallel cold 4 MiB reads shared a single fetch (31.76 ms after); warm list 0.118 ms and warm 4 MiB read 1.428 ms added zero API calls. Warm read time is effectively unchanged from the fresh control (1.413 ms). Ten atomic saves took 16.48 ms foreground (27.42 ms repeat), one upload after 989 ms observed (750 ms mock debounce). A write during a stalled upload took 1.38 ms. The queue is polled, not an exact server timestamp.
* **Why:** an earlier overlay measured 1,414 full-index checkpoints taking 8.447 s in a 12.071 s diagnostic. In this workspace a 4 KiB extending write + fdatasync measured 2.77 ms median versus 0.89 ms inside prewritten space. Five-round × 50-file probes cut churn/Python to 244/383 ms with metadata WAL alone, then 96/217 ms with inline data. Short runs overlap different portions of the initial upload burst; use the table for comparisons. Final CPU profiling sampled 37% in the low-level syscall wrapper, and the mutex profile still attributed about 390 ms of cumulative contention largely to serialized mutations. That's not foreground wall time. A single-name create with 10,000 siblings has a one-page regression test outside rollover.
* **Verification:** module verify, build, vet and repeated normal/race Go tests passed. Fault tests cover failed write-ahead intent, sync and checkpoint errors, orphan generation selection, corruption, missing state, replay, pressure, spill, eviction and hot reads during a blocked commit. Real FUSE passed the full mock suite, 12 mid-traffic SIGKILL/remount rounds, and a separate race-instrumented five-round × 50-file workload with three additional kills. Lost large-upload acknowledgment + restart caused **zero** duplicate commits. The conflicting remote edit stayed intact and the local edit pending.
* **Live smoke, not a project benchmark:** the guarded runner alone created a fresh disposable folder. Default 2 s debounce; create/atomic replacement 1.92 / 3.35 ms local, 4.429 / 4.425 s through observed cloud completion. Verified both hashes, preserved Drive ID, fresh-state cold read and trash of only that folder. No test mounts or temporary auth links remained. No existing Drive data or production service was modified.

To rerun the profile separately inside the runner's isolated environment (from `src/`, with `root` set to the absolute run directory):

```sh
python3 bench/fs.py "$root/pair.test" --rounds 20 --files 50 --profile "$root/profile"
for kind in cpu mutex block; do
    go tool pprof -top -nodecount=15 "$root/pair.test" "$root/profile.$kind"
done
```

`drivepair` must be next to the test binary for offline status. Clean JSON can be saved with `--json NEW_FILE`. The runner writes `full.json`, `crash.json`, `buffered.json`, `ablation.json` and (when race is available) `race.json`. For the old control use its own original `bench/fs.py` with `--rounds 20 --files 50`; it reads the old index format directly. Do not point it at new state.
