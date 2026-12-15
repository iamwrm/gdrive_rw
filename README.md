# gdrive_rw

DrivePair is an experimental Google Drive filesystem for Linux x86-64. Mount **My Drive** once and use ordinary paths with `cd`, `ls`, editors and shell tools. Directories load on demand; opening an uncached file downloads and verifies the whole file. Local changes are journaled and published in the background.

**Use a disposable account first.** This is a single-writer view, not multi-device synchronization. Remote changes do not refresh automatically. A successful save confirms local durability, not a completed upload. Removing a published file requests Google Drive Trash. Keep an independent backup.

## Build

Use Go 1.24+ on Linux x86-64. Mounting requires FUSE 3, `fusermount3` and access to `/dev/fuse`.

```sh
cd drivepair-go
go mod verify
go test ./...
go build -o drivepair .
```

## Try the local-first mount

Enable the Google Drive API and create a Desktop OAuth client in Google Cloud. Keep the downloaded JSON **outside the repository**. On a Linux machine with a browser, start with a new private state directory and write-enabled credentials. The login below refuses to overwrite an existing credential file.

```sh
mkdir -p -m 700 "$HOME/.drivepair"
./drivepair login --allow-write --client /private/path/client.json --save-only "$HOME/.drivepair/auth.json"
mkdir -m 700 "$HOME/DriveRW"
./drivepair fs --my-drive --write-back "$HOME/DriveRW"
```

Leave the mount process running. In a second terminal, from the same build directory:

```sh
ls "$HOME/DriveRW"
./drivepair fs --my-drive --status
# Optional: replace Example with an existing folder you want available offline.
./drivepair pin "$HOME/DriveRW/Example"
./drivepair unpin "$HOME/DriveRW/Example"
```

Close writers, check for pending work and leave the mounted directory before running `fusermount3 -u "$HOME/DriveRW"`. Unmounting does not drain the queue. Credentials, cached files and the journal are **not encrypted**. Do not delete the state directory or change accounts to fix a pending upload.

## Documentation

- [My Drive, offline pins and recovery](drivepair-go/AUTO.md)
- [Performance measurements and ablation tests](drivepair-go/TUNING.md) — real kernel FUSE with a simulated Drive API
- [Exclusive subfolder prototype](drivepair-go/FS.md) — different deletion semantics
- [Native workspaces, desktop login and legacy mounts](drivepair-go/README.md)

The repository contains source, tests and benchmark results, not prebuilt binaries. The local tests do not need a Google account. Live benchmark scripts are separate and can modify Drive.
