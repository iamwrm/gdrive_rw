# My Drive tuning — EC2, 2026-12-15

[How to use the mount](AUTO.md) · [Raw results, file hashes and control runs](bench/results/pair-fs-tune-ec2.json)

**Control:** the immediately preceding strict `fs --my-drive`, not the older synchronous mount. Both builds use a real Linux kernel FUSE mount, Go 1.27.5, 2 vCPUs, ext4, 32 MiB soft cache and 2 s content debounce. Drive is an isolated loopback HTTP server. No account, production mount, V4 workspace or installed executable was used. Delays and quotas are [model assumptions](AUTO.md#ec2-tests), not measurements of Google. No claim of a general 10× speedup.

## Results

| Task | Before | After | Interpretation |
|---|---:|---:|---|
| Cold pin, 64 × 4 KiB files, fitted delay | 33.239 s | 2.708 s | **12.27×**, one list + 64 media in both |
| Repin same folder offline | 4.04 ms | 4.14 ms | Command startup included, no API calls |
| 256 cached file edits, 1 writer | 246.9 ms | 249.1 ms | Essentially flat |
| Same, 16 writers | 264.7 ms | 48.1 ms | **5.50×** |
| Same, 48 writers | 243.6 ms | 36.8 ms | **6.61×** |
| Shell rm, 480 files among 6,480, loopback | 697.5 ms | 694.2 ms | Foreground flat |
| Same, through observed acknowledgement | 1.583 s | 729 ms | **2.17×**, 480 GET + 480 PATCH each |
| Shell rm, 10 existing swaps, fitted delay | 10.55 ms | 11.17 ms | 0.62 ms slower at median |
| Same, through observed acknowledgement | 3.200 s | 3.146 s | 20 calls, 550 modeled units each |
| One unlink through observed acknowledgement, zero injected delay | 199.9 ms | 18.4 ms | Poll-aligned loopback workload only |

- The fitted base is 507.43 ms, from the previous 24 s scenario, **not re-fitted**. The simulator allows independent requests to overlap. A 64-file cold pin spends 12,900 modeled units either way. One cold 4 MiB pin was unchanged (~1.14 s) because there was no parallel work. Reads after SIGKILL and offline remount verified all 64 files. Neither timing includes a large-object throughput limit.
- Cached edit tests warm 256 of 2,000 files and overwrite 512 bytes each using open/write/close without truncation. Each binary ran eight edit rounds with alternating order. Four rounds also measured the 480-file shell wildcard with blocking wait. We discarded an earlier set of shell timings because Python's subprocess timeout used polling and rounded up short commands. The edit phase did not use that subprocess. Medians, not best runs. Each edit run checked **all bytes** after killing the daemon and remounting offline. No remote calls during edit timing. Disk latency varies on a shared host.
- The 10-file fitted shell comparison uses the median of eight invocations per binary (two fresh mounts each, four disjoint globs per mount, ABBA order). The independent one-shot `fs_auto.sample` comparison was 6.31 → 9.63 ms foreground and 3.170 → 3.173 s total. Do not interpret one low-millisecond sample as a trend. First listing stayed at ~1.22 s, cold small read at ~510 ms, and single edit through cloud confirmation at ~4.22 s. The 2 s debounce and conflict checks are unchanged.
- All completion times start **before** the command. They include scheduling and observation overhead. The local status command replays the journal, and completion polling can overshoot. The single-unlink probe deliberately starts again just after the previous acknowledgement, so the 200 ms polling control is near its *worst phase*, not a random-arrival average. No claim that a Drive round trip takes 18 ms.

## Ablations and decisions

1. **Pin concurrency.** At 100 ms base, overlay widths 1 / 8 / 16 took 6.678 / 0.991 / 0.591 s. Production uses batches of up to 16 sharing the My Drive HTTP limit, previously eight slots. Other mounts keep their old limits. A pin still uses the same verified cold-open path, keeps partial work and checks completeness. More concurrency can consume quota and local space faster. A 35-file throttle test stopped within one batch, reported an incomplete pin, retried and verified every file offline. Simultaneous foreground misses can contend for those slots.
2. **Metadata wakeup.** Keep the periodic worker for retries and trimming, but wake it for moves and Trash. Wait 12 ms to collect adjacent unlinks. With zero injected delay, disabling early wake / waiting 4 ms / waiting 12 ms gave 193.8 / 5.7 / 13.5 ms to observe a single server commit. The 4 ms variant put more work in competition with the ten-unlink foreground burst (13.9 vs 10.2 ms). These overlays use Python glob + unlink to isolate the scheduler, not the separate shell measurements.
3. **Write barriers.** Independent subagent ablations with 16 writers measured ~252 ms with the worker enabled, ~71 ms grouping inline intent barriers, ~51 ms also remembering the synced generation. The final implementation stages immutable inline data under the writer, then shares the required barrier before replying. Blob intent still precedes data mutation. A close skips unrelated writes only when the exact generation was forced. Disabling sync or WAL logging was diagnostic only, never shipped.
4. **Queue and acknowledgements.** The durable record format is unchanged. Rebuild a sequence list and per-ID chains once at startup. A move cannot overtake an older action on its ID. Up to four independent Trash acknowledgements share a status lock and a force, but still have individual replay records. Flush the selected prefix before remote mutation even if an unlink reply is outstanding. An independent acknowledgement-only overlay reduced median 480-file foreground time (683 → 531 ms), but that result **did not carry over** to the full build. The end-to-end improvement above did.
5. **Queue selection only.** At 10,000 ready, independent pending deletes, selecting four took 1.208 ms and ~875 kB of allocations before, versus 0.328 µs and 768 B after (three Go benchmark samples, median). This excludes index construction, retained memory, I/O and HTTP. Delayed heads can still require a scan. Do not use this microbenchmark ratio as a filesystem speedup.

**Size:** duplicate conditional metadata PATCH, source ETag handling and empty-destination checks were consolidated across the two mount implementations. Formatted `pair*linux.go` went from 2,360 to 2,366 lines. All production Go (excluding `*_test.go`, including shared helpers) went from 5,588 to 5,610. **No 50% reduction**. The new queue indexes and concurrency handling cost code; no compatibility, durability or conflict checks were removed to hit a line target.

## Verification and reproduction

Go module verification, vet, repeated unit and race tests, normal and race kernel tests. Coverage includes a delayed per-ID head, mixed success/conflict in a batch across checkpoint rollover, a failed pre-PATCH barrier, forced and subsequent inline generations, lost replies, quota responses, pin resume and offline reuse. The subfolder regression harness additionally exercised 12 strict and 3 buffered SIGKILL rounds and 3 strict rounds under race. This is not power-loss testing. No deployment.

Run `DRIVEPAIR_BENCH_HOST=your-ssh-alias sh bench/fs-ec2.sh` from the project to use a new isolated EC2 workspace. No live flag. Inside that Linux workspace after building adjacent test and CLI binaries, from its source directory:

```sh
python3 bench/fs_tune.py "$root/pair.test" "$root/tune-next.json" --ablate
python3 bench/fs_tune.py "$root/pair.test" "$root/fit-next.json" --delay .5074295291967545
python3 bench/fs_tune.py "$root/pair.test" "$root/shell-next.json" --only shell --delay .5074295291967545
go test -run '^$' -bench '^BenchmarkTrashBatch' -count=3 -benchtime=300ms .
```

For the control, use the same harness and a fresh test binary and CLI built from the before sources. The microbenchmark alone can be overlaid on that source. The recorded hashes describe the benchmark snapshots before publication. Machine-specific hostnames, workspace paths and the private subfolder exclusion are not part of the public distribution. Copy selected inputs into fresh private workspaces for new runs; never use diagnostic binaries with real state.
