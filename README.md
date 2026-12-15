# DrivePair

DrivePair mounts Google Drive on Linux. `fs` lists directories on demand and downloads an entire file on first open, checking its size and MD5. You can work offline on cached files. Uploads run in the background.

**Experimental. Use a disposable account and keep a backup.** Give each Drive path one writer. DrivePair does not continuously pull remote changes, and another client can race an upload.

| Command | What happens when you remove a published file? |
| --- | --- |
| `fs --my-drive` | Queues Drive Trash with no grace period. `rm -r` can trash a whole tree. |
| [`fs --folder ID`](drivepair-go/README.md#exclusive-subfolder) | Hides the name locally and keeps the remote file. |
| [`mount`](drivepair-go/README.md#online-mount) | Read-only by default. Writable mounts send the file to Trash immediately. |
| [`v4 pin` or `workspace checkout`](drivepair-go/README.md#local-workspaces) | Keeps the remote file unless you opted into `--mirror`. |

## Mount My Drive

Use Go 1.24+, FUSE 3, `fusermount3` and access to `/dev/fuse`. Enable the Google Drive API in [Google Cloud](https://console.cloud.google.com/) and create a Desktop OAuth client. Store the downloaded JSON outside this repository.

On Linux with a browser, start with a new `~/.drivepair` directory. For a headless server, use [SSH login](drivepair-go/README.md#ssh-login) instead.

```sh
cd drivepair-go
go test ./...
go build -o drivepair .
mkdir -m 700 "$HOME/.drivepair" "$HOME/DriveRW"
./drivepair login --client /private/path/client.json --allow-write --save-only "$HOME/.drivepair/auth.json"
./drivepair fs --my-drive --write-back "$HOME/DriveRW"
```

`--allow-write` requests full Drive access. `--save-only` refuses to overwrite credentials. Use an empty mountpoint outside `~/.drivepair`, not `~/Drive`.

Leave the mount running. In another terminal, from `drivepair-go/`:

```sh
ls "$HOME/DriveRW"
./drivepair fs --my-drive --status
```

A successful `fsync` or writable close confirms **local storage, not upload**. The default upload delay is two seconds after the last edit. A published file or folder can move without a download, but cannot move over an existing name. Saving an unpublished temporary file over a published file keeps the destination's Drive ID.

New scratch files such as `*.swp`, `*~` and [ignored names](drivepair-go/README.md#ignored-names) stay local. Existing remote files with those names are still visible and can be trashed. Google-native documents, shortcuts and duplicate names are not supported as ordinary files.

## Offline files, refresh and history

These commands apply only to `fs --my-drive`. Replace `Example` with an existing directory.

```sh
./drivepair pin "$HOME/DriveRW/Example"
./drivepair unpin "$HOME/DriveRW/Example"
```

`pin` downloads a subtree and protects it from eviction. You cannot pin the mount root. If status shows `pin-incomplete`, fix any errors and run `pin` again. `unpin` allows eviction without deleting files. `--cache-mib` defaults to 2048 and covers only closed, clean, unpinned data. Leave extra space for pins, edits and temporary files.

```sh
./drivepair refresh "$HOME/DriveRW"
./drivepair history --failed --since 24h
./drivepair history -n 0 -f
```

Close files and wait for zero pending changes before `refresh`. It checks known files by name and Drive ID, downloads changed cached or pinned copies, and updates metadata for uncached files. It does not import additions, moves, deletions or replacements with new IDs. A failed refresh can leave some files updated. Reopen files afterward.

`history` reads a rotating local log, even while unmounted. It shows the last 50 matching attempts by default. Use `--push` or `--pull` to filter. Use `--status` for outstanding work.

## Stop and recover

Close writers, check `--status` for zero pending changes and verify important files on Drive. Leave the mount in every shell, then run `fusermount3 -u "$HOME/DriveRW"`. **Unmounting does not finish uploads.** Remount with the same account and state to resume.

Credentials, history and file data are unencrypted. My Drive state in `~/.drivepair/fs-auto-v1/` is bound to the exact bytes of `auth.json`. Even reformatting that file changes the binding. On conflicts, copy unsent files out of the mount and compare both versions. On journal errors, stop and preserve the entire state directory, not just `index.json`. Do not reset state or replace credentials to clear the queue.

See [other modes and installation](drivepair-go/README.md) and [tests and benchmarks](drivepair-go/bench/PERFORMANCE.md).
