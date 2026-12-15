# DrivePair Go V4 — native Linux workspaces

**Experimental Linux x86-64 My Drive mode:** [local-first mount and optional offline pins](AUTO.md). `drivepair fs --my-drive --write-back EMPTY_DIRECTORY` queues real Drive moves and Trash, unlike the subfolder prototype. `drivepair pin PATH` and `unpin PATH` apply only to this mount, not to V4 workspaces. Single writer; no continuous pull from other clients. See the [source build and safety notes](../README.md).

**Separate experiment:** [`drivepair fs`](FS.md) is a new opt-in Linux FUSE command for ordinary paths, demand-loaded local files and queued write-back. The prototype was built and tested on EC2 in an isolated directory, not installed. [Benchmarks and limitations](FS.md#results-ledger) show substantial small-file write overhead. Do not use it on existing data. Nothing installs it, runs it on login, or changes V3, V4 or legacy `mount` activation.

**No mount, no placeholders.** Source build required. The legacy mount instructions below describe a different mode. V4 requires Linux, a normal local filesystem supporting statx creation times, and DrivePair credentials. It never starts FUSE. Use `~/.drivepair/drivepair v4` directly or install `v4.sh` beside it and source it:

```sh
source ~/.drivepair/v4.sh
dp4 ls                              # My Drive metadata only
dp4 ls 'School/My Paper'            # no recursive download
dp4 cat --offset 0 --length 4096 'Datasets/raw.bin' > /tmp/header.bin
dp4 get 'School/notes.pdf' /tmp/notes-local.pdf  # standalone copy; refuses overwrite
dcd 'School/My Paper'               # pin if absent, then cd into ~/Drive/School/My Paper
dp4 status 'School/My Paper'
```

* `ls` and `cat` address the **remote** version. Metadata is cached for 60 seconds, and `--refresh` bypasses cached listings. `cat` reads only intersecting 1 MiB blocks. A shared on-disk LRU holds up to 512 MiB of clean block payloads per login, separate from pins. It serializes block reads across processes. Eviction never touches the worktree. Trace data is disabled in the production build.
* `get` downloads one whole ordinary file with checksum verification and atomic publication. It is not a sync registration. `pin` downloads only the selected directory subtree (up to four files concurrently), preflights a 1 GiB disk reserve, and verifies file checksums. Existing destination directories and overlapping V4 pins are rejected. V3 ignore rules below also apply. Use `dp4 ls` to inspect unsupported or duplicate entries. Do not pin overlapping V3/V4 workspaces.
* `dcd` is opt-in, not a replacement for shell `cd`. Ordinary paths, Vim, and compilers operate on pinned local files only. There is no transparent kernel interception of missing paths. Pinned projects stay on disk and remain usable offline; catalog browsing is not a bidirectional sync.
* **Pinning never starts uploads.** Use `dp4 start 'School/My Paper'` to enable a persistent systemd user uploader, `dp4 stop 'School/My Paper'` to disable it, or `dp4 push 'School/My Paper'` for an explicit one-shot push with the worker stopped. These commands require the installed `drivepair-work@.service` and write credentials for background sync. Use exactly the pin root. Changes sync one way; keep one writer per prefix. To opt into moves and delayed trash, explicitly run `dp4 pin --mirror 'School/My Paper'` instead of the first dcd. Read the V3 safety restrictions below.
* A cold `ls` lists only the path components plus the requested directory. Do not expect `ls ~/Drive` to show unpinned remote entries. `~/Drive` must not be a FUSE mount. Existing V3 projects stay under `~/DriveWork`.

## Legacy V3 and FUSE reference

Experimental on-demand Google Drive mount. Start read-only with a small folder. Linux server only. Binaries include the Go runtime. No Python, Node.js, Rclone or compiler is needed to run them.

## Local project workspaces (Linux, build from source)

Use `~/Drive` to browse. For a project, check out **one exclusively owned folder** to a normal local filesystem under `~/DriveWork`. Do not edit the same folder through the mount or another client while using the workspace. This is one initial download followed by one-way background uploads, not bidirectional sync. A normal save or fsync confirms the local copy only. Local storage must survive until the upload completes.

Install the rebuilt executable at `~/.drivepair/drivepair` and `drivepair-work@.service` under `~/.config/systemd/user/`, then run `systemctl --user daemon-reload`. You need write-enabled credentials. The original prebuilt binaries do not include this feature. Example (replace the My Drive path with an existing project):

```sh
D=$HOME/.drivepair/drivepair
$D workspace checkout paper '/School/My Paper'  # or supply the Drive folder ID
systemctl --user enable --now drivepair-work@paper.service
cd ~/DriveWork/paper
$D workspace status paper
journalctl --user -u drivepair-work@paper.service -n 20
```

Use a different simple local name for each independent prefix. Don't check out overlapping prefixes. `status` compares the local tree with the last acknowledged index, not the remote. To hand off to another machine, stop editing, stop the service, run a final push and verify **zero pending** and the remote contents. Use a fresh checkout after someone else has edited the remote. Never reuse a stale local copy for handoff.

```sh
systemctl --user disable --now drivepair-work@paper.service
$D workspace push paper && $D workspace status paper
```

* Checkout downloads the entire selected subtree to a temporary directory, verifies MD5, and publishes it only when complete. Use a small project, not a whole Drive. Unsupported Google-native files, shortcuts or duplicate names abort checkout. Linux permissions, executable bits, symlinks and special files are not synchronized.
* Workspace v3 uses Linux inotify with a watch per included directory. Every 200 ms between upload batches it drains events, coalesces paths and checks just the affected metadata. A one-second quiet period precedes upload. It reconciles the full tree on startup, every five minutes, on directory changes and after event overflow. If watch setup fails it falls back to scans every two seconds. The 200 ms interval is not a sync deadline: uploads may be in progress.
* The private state directory `~/.drivepair/workspaces/NAME` contains the acknowledged `index.json` and pending `queue.json`. Checkpoints use fsync, atomic rename and directory fsync. The queue stores the latest local signature per path, retry count, last error and deadline; the actual bytes live in the worktree. Upload up to 16 paths per batch, four files concurrently. Failures retry individually with up to one minute of backoff. Restart reconciles outstanding jobs with local files and the index. By default a missing local file drops its job without deleting the remote; `--mirror` explicitly changes this behavior. Keep the worktree and state directory until verified. This is not an archive or an exactly-once log. If a remote conflict persists, inspect `workspace status NAME` and the service journal.
* Files up to and including 1 MiB use an in-memory snapshot and a single multipart upload after a metadata check. Larger files use a private disk snapshot (copy-on-write clone when supported, copy and hash in one pass otherwise), then a resumable session with one PUT. MD5 is computed once per snapshot and checked against the server result. Reserve disk space for the project plus up to four simultaneous large snapshots. The mount's 256 MiB limit does not apply.
* By default missing local files are **not deleted on Drive**. Renames create the new path and leave the old remote path in place. `status` reports retained paths separately. Empty directories are supported. This is not a backup of every intermediate revision.
* Optional one-way mirror (new checkouts only): `~/.drivepair/drivepair workspace checkout paper '/School/My Paper' --mirror`. This mode persists for the checkout. Local changes are authoritative; there is still no remote pull. Only use it on an exclusively owned prefix and a filesystem with statx birth times. Ordinary moves within the worktree preserve Drive IDs when the local object identity is unambiguous. Moving outside the workspace or into an ignored location counts as removal. A cross-filesystem move may become upload then trash. Files replaced by editors are uploaded as edits at their original path.
* Mirror mode sends missing tracked paths to **Drive trash**, not permanent deletion, after a minimum 30-second grace period and after outstanding uploads. Restoring the local path during the grace period cancels removal. `push` does not bypass this delay. More than 20 simultaneous outstanding removals, a replaced checkout root, remote content conflicts, or nonempty remote directories can block sync. Review `workspace status` and the service journal; do not wipe a local checkout while its service is active. Keep an independent backup. For an isolated live test use `python3 bench/live.py ~/.drivepair/drivepair --create-disposable-drive-folder --mirror --restart`.
* Both directions skip `.git`, `.venv`, `.env`, `.env.local`, `__pycache__`, `.pytest_cache`, `.mypy_cache`, `.DS_Store`, hidden Vim `.sw?` files, and suffixes `~`, `.pyc`, `.o`, `.aux`, `.fls`, `.fdb_latexmk`, `.synctex.gz`. Other files including dotfiles, binaries and logs can upload even if gitignored. Keep secrets and large build trees outside the workspace. Configure other editor scratch paths outside it.
* `python3 bench/worktree.py /tmp` creates and removes its own local test tree. `python3 bench/live.py ~/.drivepair/drivepair --create-disposable-drive-folder` uses a unique real Drive test folder, validates uploads and fresh checkout, then moves the test folder to Drive trash. Do not run the local benchmark inside a live FUSE mount: file operations can change Drive contents.

## 1. Prepare the server

Use a trusted Linux account with SSH access. Check `uname -m` on the server. Choose linux-amd64 for x86_64, linux-arm64 for aarch64. The server needs /dev/fuse and fusermount3 or fusermount. On Ubuntu/Debian, install the helper with `sudo apt install fuse3`. Check `ls -l /dev/fuse`. Some virtual hosts and containers disable FUSE.

Build the desktop and server binaries from source with `sh build.sh` on Linux. This produces `bin/` and `SHA256SUMS` locally; binaries are not distributed here.

## 2. Connect once from the computer with your browser

If you already have ~/.drivepair/auth.json from the Python version, skip login. Stop the old mount and copy the matching Linux binary to ~/.drivepair/drivepair on your server with mode 700. Keep the existing credentials. Do not run the original full-copy scanner on this mount.

Otherwise use [Google Cloud Console](https://console.cloud.google.com/) to create a project, enable Google Drive API, configure Google Auth Platform, add yourself as a test user if required and create a **Desktop app** OAuth client. Keep the downloaded client JSON outside the repository and pass `--client /private/path/client.json` after `login`. Google external testing refresh tokens for Drive generally expire after seven days. See [Google OAuth](https://developers.google.com/identity/protocols/oauth2/native-app). Keep client.json private. Do not put it in a shared folder.

Choose one login command below. Replace me@server with an SSH host or alias that you trust and already use. All examples target an x86-64 Linux server. For an ARM server specify --install ./bin/drivepair-linux-arm64. Flags go before the host or mount directory.

**Linux x86-64 desktop, same architecture as server**

```sh
./bin/drivepair-linux-amd64 login me@server
```

**Apple Silicon Mac** (use darwin-amd64 for Intel Macs)

```sh
./bin/drivepair-darwin-arm64 login --install ./bin/drivepair-linux-amd64 me@server
```

**Windows x64 PowerShell**

```powershell
.\bin\drivepair-windows-amd64.exe login --install .\bin\drivepair-linux-amd64 me@server
```

Open the printed URL on this same computer within five minutes. Sign in and approve access. The client checks OAuth state and PKCE on a temporary loopback listener. The system SSH client installs the selected binary and transfers credentials over stdin. Expect up to two SSH prompts. The server needs a normal shell, mktemp, cat, chmod and mv. Existing ~/.drivepair/drivepair and ~/.drivepair/auth.json are replaced. Use --install skip for credential renewal alone. No SSH port forwarding or manual token transfer.

**Permission scope (source build):** login requests read-only access to all of My Drive by default. Use `login --allow-write` only if you need full access. Existing tokens and prebuilt 0.1 binaries retain their original permissions. Rebuild both desktop and server from source for this behavior. The software stores the refresh token in plaintext in a private server directory. Stop the process before changing accounts. Use separate Linux accounts for separate Drives. Revoke access through Google account settings when finished.

## 3. Mount on Linux

```sh
~/.drivepair/drivepair mount "$HOME/Drive"
```

The directory must be empty and writable by your account. The client creates it if absent. An existing empty /mnt/gdrive works too. Access it from another terminal. Press Ctrl+C after closing open files, or run `fusermount3 -u "$HOME/Drive"`. Use one mount per Linux account. For a single folder use the ID after /folders/ in its Drive URL.

```sh
~/.drivepair/drivepair mount --folder FOLDER_ID --cache-mib 512 --ttl 15s "$HOME/Drive"
```

Optional user service for My Drive after a successful manual test. Stop the foreground mount first. Copy drivepair.service onto the server, then run these commands beside it. Edit ExecStart first to restrict the folder. The service runs while your systemd user manager is active.

```sh
mkdir -p ~/.config/systemd/user
cp drivepair.service ~/.config/systemd/user/
systemctl --user daemon-reload
systemctl --user enable --now drivepair.service
```

To stop it use `systemctl --user disable --now drivepair.service`.

## On-demand behavior

* Opening a normal file fetches metadata only. Reads fetch aligned 1 MiB blocks and check file version on each miss. There are up to four concurrent block fetches and eight simultaneous API requests. Concurrent misses for the same block share a download. Reads have no client-side file size cap.
* Clean disk blocks are keyed by Drive ID, version and byte range under ~/.drivepair/go-cache. A 512 MiB default limit applies to clean block payloads, excluding filesystem overhead, temporary files, edits and recovery copies. Use --cache-mib 0 to clear and disable the persistent block cache. Memory indexes are rebuilt at startup using modification order. Eviction uses LRU while running. The cache is unencrypted.
* Directory listings page through that directory and reuse the resulting metadata for subsequent listings and name lookups until `--ttl` expires. Local uploads and directory creation invalidate the parent listing. Use `--ttl 0s` to disable metadata caching. They do not recursively scan the tree. An indexer or backup tool that reads every file can still download everything. Metadata expires after 15 seconds by default. Reopen changed files. Existing handles can serve old cached bytes or return ESTALE on misses.
* This version supports ordinary My Drive files. Native Docs, Sheets, Slides, shortcuts, duplicate or invalid Linux names and shared drives are outside scope. No offline mirror or background content sync. A network failure can return an I/O error. Requests include a metadata check per uncached block, so internet latency can strongly affect speed.

## Optional write-back

```sh
~/.drivepair/drivepair mount --folder FOLDER_ID --write-mib 256 "$HOME/Drive"
```

Test only with disposable data. Allows creating directories and files and editing one file at a time. First non-truncating modification stages a full copy of the file, subject to the separate write limit. Flush or fsync uploads the whole edited file and verifies the returned MD5. Nonempty uploads use a resumable session with one PUT. There is no automatic resume. Truncation may be committed before the next write. Check application close errors. Concurrent remote edits after the version check can still race with upload. Avoid databases and concurrent editors. Close writers before changing names.

**Linux source build, writable `mount` only:** `rm` moves an ordinary file to Google Drive Trash, never directly to permanent deletion. `rmdir` does the same for an empty folder. `rm -r` can still trash an entire tree entry by entry. `mv` renames or moves files and folders inside the same mount by updating their existing Drive IDs. Existing targets are refused, even with `mv -f`: Drive has no atomic replacement, so editors that rely on replacing an existing file may not save. Cross-filesystem `mv` can instead copy and delete; it is not a Drive rename.

These operations are online and immediate, with no workspace grace period. They can return `EBUSY` while a writable handle is open. The mount checks for duplicate names, stale IDs/versions and changed parents; it uses If-Match when Drive provides an ETag. Another Drive client can still race the checks, and a lost reply can leave an operation applied despite a local error. Verify the result before retrying. Read-only mounts and the separate `drivepair fs` experiment are unchanged. Restart the mount to use an updated binary; close editors and leave the mount in all shells first.

If an upload fails, inspect ~/.drivepair/change-* and the associated .json file for the original name and parent ID. Stop the mount before managing recovery files. Preserve the data outside the mount and reconcile manually. Recovery files can accumulate beyond the clean cache budget. Keep backups.

## Implementation and tests

Go with go-fuse/v2, golang.org/x/oauth2, net/http and the [Drive v3 REST API](https://developers.google.com/workspace/drive/api/guides/manage-downloads). File-backed cache with in-memory indexing. No database or C bindings. Build from source with Go 1.24+ and `sh build.sh` on Linux. The original release was compiled with Go 1.26.12 and CGO_ENABLED=0.

```sh
go test -v ./...
go test -race ./...
go vet ./...
go mod verify
go test -count=5 -v -run '^TestBench$'
DRIVEPAIR_FUSE_TEST=1 go test -v -run '^TestKernelMount$'
```

Tests use a local HTTP server, a synthetic 4 TiB file and a temporary disk cache. No account is required. The race detector needs a supported Go environment with a C compiler. The last command needs a working FUSE device. It mounts a temporary simulated Drive, reads the tail of a large file, creates a file and checks fsync. The kernel mutation test also exercises GNU mv/rm, cross-directory file and folder moves, collisions, listing invalidation and trash of empty folders.

Historical build notes: The two recovery messages during TestEdit are expected for a simulated conflict. Nine tests passed, including the loopback OAuth callback and simulated PKCE exchange. Race tests, vet and module verification passed. The Linux test environment lacked /dev/fuse. The kernel test was skipped. Live Google, SSH deployment, service startup, macOS, Windows and ARM execution remain unverified.

Across five runs the median cold read speed was 270.1 MiB/s (range 69.8–345.4) for 32 MiB of sequential simulated content. The median time for 1,000 warm 4 KiB reads was 3.78 ms. The cache stayed at 4 MiB. These are local cache and HTTP tests excluding FUSE kernel overhead, real Drive quotas and internet latency.
