# DrivePair commands

See [Build and mount My Drive](../README.md) for setup, offline pins, refresh and recovery. Run the examples below from `drivepair-go/`. Use separate, non-overlapping folders for each mode.

## SSH login

On Linux, `sh build.sh` produces binaries in `bin/` and a `SHA256SUMS` file. Run the binary for your desktop on the computer with your browser. Pass the Linux binary for the server to `--install`. For example, from an Apple Silicon Mac to an x86-64 server:

```sh
./bin/drivepair-darwin-arm64 login --client /private/path/client.json --install ./bin/drivepair-linux-amd64 user@server
```

Open the printed URL on the same computer within five minutes. Login requests read-only access unless you add `--allow-write` before the host. SSH deployment **replaces** `~/.drivepair/drivepair` and `~/.drivepair/auth.json` on the server. `--install skip` replaces only the credentials. Do not overwrite credentials bound to existing My Drive state.

## Exclusive subfolder

Use a new, disposable My Drive folder, not `root`. Use its ID from the Drive URL, not its name. This mount requires write access.

```sh
mkdir -m 700 "$HOME/test-mnt"
./drivepair fs --folder FOLDER_ID --write-back "$HOME/test-mnt"
```

Check `./drivepair fs --folder FOLDER_ID --status` in a second shell before unmounting. The [My Drive shutdown and recovery steps](../README.md#stop-and-recover) apply, but state lives in `~/.drivepair/fs-v1/FOLDER_ID/`. Back up older single-index state before mounting: the journal upgrade is one-way.

- Removing a file hides it locally. Renaming a file publishes a copy and leaves the source on Drive. Recreating a retained name can overwrite the original remote file. Published directories cannot be renamed.
- [Ignored names](#ignored-names) are hidden on Drive listings and stay local when created. Moving a file to an included name can upload it.
- Only this mode accepts `--buffered`. Power loss can undo a close, create, rename or unlink. For local durability, `fsync` the file and its parent directory after replacement. Leave buffering off for anything you cannot rebuild.

## Online mount

```sh
./drivepair mount --folder FOLDER_ID "$HOME/Drive"
```

Omit `--folder` for My Drive. Reads fetch 1 MiB blocks. The default disk cache is 512 MiB and metadata expires after 15 seconds. Reopen files to see changes. The supplied `drivepair.service` mounts My Drive read-only at `~/Drive`. Do not use that path for V4 workspaces while mounted.

`--write-mib 256` enables writes with a 256 MiB staging limit and requires write credentials. Only one writer can open at a time. Flush and `fsync` upload the whole edit. Renames refuse existing targets, so editors that replace files may fail. `rm` and `rmdir` request Trash immediately. Check close errors and preserve unsent edits and their `.json` sidecars under `~/.drivepair/change-*`.

## Local workspaces

Workspaces download a project once to a native Linux filesystem. They do not pull later remote edits. Use a new checkout after another writer changes the remote. Keep the local tree and `~/.drivepair/workspaces/` until uploads are verified.

### By Drive path

```sh
./drivepair v4 ls 'School'
./drivepair v4 cat --offset 0 --length 4096 'School/data.bin' > header.bin
./drivepair v4 get 'School/notes.pdf' notes.pdf
./drivepair v4 pin 'School/My Paper'
./drivepair v4 status 'School/My Paper'
./drivepair v4 push 'School/My Paper'
```

`ls` and `cat` read remote data; `--refresh` bypasses cached listings. `get` creates a standalone copy and refuses overwrite. `v4 pin` creates `~/Drive/School/My Paper` without starting uploads. It requires filesystem birth times, an unused destination and no overlapping pins. Use the exact pin root for `status`, `push`, `start` and `stop`.

With the binary installed at `~/.drivepair/drivepair`, source `v4.sh` in Bash or Zsh for `dp4` and `dcd`. `dcd 'School/My Paper'` pins the directory if absent and enters it.

### By local name

```sh
./drivepair workspace checkout paper '/School/My Paper'
./drivepair workspace status paper
./drivepair workspace push paper
```

This alternative checks out to `~/DriveWork/paper` and accepts a folder ID instead of an absolute Drive path. Checkout and uploads require write access. `status` compares local files with the last acknowledged index, not with Drive.

### Uploads and removals

Run `push` with the worker stopped. For background uploads, install the binary at `~/.drivepair/drivepair`, copy `drivepair-work@.service` into `~/.config/systemd/user/` and run `systemctl --user daemon-reload`.

| Workspace | Start | Stop |
| --- | --- | --- |
| V4 | `./drivepair v4 start 'School/My Paper'` | `./drivepair v4 stop 'School/My Paper'` |
| Named | `systemctl --user enable --now drivepair-work@paper.service` | `systemctl --user disable --now drivepair-work@paper.service` |

By default, renames upload a new path and removals leave the old remote path intact. To propagate moves and removals, choose `v4 pin --mirror PATH` or `workspace checkout NAME /PATH --mirror` at checkout. Mirror mode requires filesystem birth times. Moving outside the tree or into an ignored path counts as removal. Trash waits at least 30 seconds and for outstanding uploads. `push` cannot bypass that delay. More than 20 outstanding removals block bulk Trash.

### Ignored names

Workspaces skip `.git`, `.venv`, `.env`, `.env.local`, `__pycache__`, `.pytest_cache`, `.mypy_cache`, `.DS_Store`, hidden Vim `.sw?` files and names ending in `~`, `.pyc`, `.o`, `.aux`, `.fls`, `.fdb_latexmk` or `.synctex.gz`. Other files can upload even if listed in `.gitignore`. Keep secrets outside the tree.
