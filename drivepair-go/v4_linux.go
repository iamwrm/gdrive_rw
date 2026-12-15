package main

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"sort"
	"strings"
	"syscall"
	"time"

	"golang.org/x/sys/unix"
)

const v4Usage = `drivepair v4 ls [--refresh] [REMOTE]
drivepair v4 cat [--refresh] [--offset BYTES] [--length BYTES] REMOTE
drivepair v4 get REMOTE NEW_LOCAL_FILE
drivepair v4 pin [--mirror] REMOTE_DIRECTORY
drivepair v4 {start|stop|status|push} REMOTE_DIRECTORY`

// Catalogs and clean blocks are disposable. Neither points at a worktree.
type catalog struct {
	api     *drive
	dir     string
	refresh bool
}

func remotePath(s string) (string, error) {
	s = strings.Trim(s, "/")
	if s == "" {
		return ".", nil
	}
	if !filepath.IsLocal(s) || filepath.Clean(s) != s || s == "." || strings.ContainsRune(s, 0) {
		return "", errors.New("expected a canonical My Drive path without . or ..")
	}
	return s, nil
}

func (c catalog) list(ctx context.Context, id string) (map[string]item, error) {
	path := filepath.Join(c.dir, fmt.Sprintf("%x.json", sha256.Sum256([]byte(id))))
	if !c.refresh {
		if info, err := os.Stat(path); err == nil && time.Since(info.ModTime()) < time.Minute {
			var m map[string]item
			if data, e := os.ReadFile(path); e == nil && json.Unmarshal(data, &m) == nil && m != nil {
				return m, nil
			}
		}
	}
	m, err := c.api.list(ctx, id, "")
	if err != nil {
		return nil, err
	}
	b, err := json.Marshal(m)
	if err != nil {
		return nil, err
	}
	f, err := os.CreateTemp(c.dir, ".catalog-")
	if err != nil {
		return nil, err
	}
	defer os.Remove(f.Name())
	_, err = f.Write(b)
	if err = errors.Join(err, f.Close()); err != nil {
		return nil, err
	}
	if err = os.Rename(f.Name(), path); err != nil {
		return nil, err
	}
	return m, nil
}

func (c catalog) resolve(ctx context.Context, path string) (item, error) {
	f := item{ID: "root", MimeType: folder}
	if path == "." {
		return f, nil
	}
	for _, name := range strings.Split(path, "/") {
		if !f.dir() {
			return item{}, syscall.ENOTDIR
		}
		m, err := c.list(ctx, f.ID)
		if err != nil {
			return item{}, err
		}
		next, ok := m[name]
		if !ok {
			return item{}, syscall.ENOENT
		}
		if next.ID == "" {
			return item{}, syscall.ENOTUNIQ
		}
		if !next.visible() {
			return item{}, syscall.ENOTSUP
		}
		f = next
	}
	return f, nil
}

func (c catalog) printDir(ctx context.Context, f item, out io.Writer) error {
	if !f.dir() {
		return syscall.ENOTDIR
	}
	m, err := c.list(ctx, f.ID)
	if err != nil {
		return err
	}
	names := make([]string, 0, len(m))
	for name := range m {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		child := m[name]
		kind := "file"
		switch {
		case child.ID == "":
			kind = "duplicate"
		case !child.visible():
			kind = "unsupported"
		case child.dir():
			kind = "dir"
		}
		if _, err = fmt.Fprintf(out, "%s\t%d\t%q\n", kind, child.Size, name); err != nil {
			return err
		}
	}
	return nil
}

func lockV4(dir, name string) (*os.File, error) {
	f, err := os.OpenFile(filepath.Join(dir, name), os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, err
	}
	if err = syscall.Flock(int(f.Fd()), syscall.LOCK_EX); err != nil {
		f.Close()
		return nil, err
	}
	return f, nil
}

func (c catalog) stream(ctx context.Context, f item, offset, length int64, out io.Writer) error {
	if f.dir() {
		return syscall.EISDIR
	}
	if offset < 0 || length < -1 {
		return syscall.EINVAL
	}
	if length == 0 || offset >= f.Size {
		return nil
	}
	end := f.Size
	if length >= 0 && length < end-offset {
		end = offset + length
	}
	lock, err := lockV4(c.dir, "blocks.lock")
	if err != nil {
		return err
	}
	defer lock.Close()
	cache, err := newCache(filepath.Join(c.dir, "blocks"), 512*MiB)
	if err != nil {
		return err
	}
	cache.persistAccess = true
	b := make([]byte, MiB)
	for offset < end {
		n, err := cache.read(ctx, c.api, f, offset, b[:min(end-offset, MiB-offset%MiB)])
		if err != nil {
			return err
		}
		if n == 0 {
			return io.ErrUnexpectedEOF
		}
		written, err := out.Write(b[:n])
		if err != nil {
			return err
		}
		if written != n {
			return io.ErrShortWrite
		}
		offset += int64(n)
	}
	return nil
}

func pinName(path string) string {
	digest := sha256.Sum256([]byte(path))
	return fmt.Sprintf("v4-%x", digest[:16])
}

type pinInfo struct{ Path, Key string }

// Refuse to stage data on the legacy FUSE mount, or to follow symlinks
// through an existing project into another directory.
func nativePath(home, path string, create bool) (string, error) {
	dir := home
	parts := append([]string{"Drive"}, strings.Split(path, "/")...)
	for i, part := range parts {
		dir = filepath.Join(dir, part)
		if create && i == len(parts)-1 {
			break
		}
		if create {
			if err := os.Mkdir(dir, 0700); err != nil && !os.IsExist(err) {
				return "", err
			}
		}
		fi, err := os.Lstat(dir)
		if err != nil {
			return "", err
		}
		if !fi.IsDir() {
			return "", fmt.Errorf("not a native directory: %q", dir)
		}
		var stat unix.Statfs_t
		if err = unix.Statfs(dir, &stat); err != nil {
			return "", err
		}
		if stat.Type == unix.FUSE_SUPER_MAGIC {
			return "", errors.New("refusing a FUSE-backed workspace")
		}
	}
	return dir, nil
}

func (p *project) loadPin(home, name string) error {
	b, err := os.ReadFile(filepath.Join(p.state, "pin.json"))
	if err != nil {
		return err
	}
	var pin pinInfo
	if err = json.Unmarshal(b, &pin); err != nil {
		return err
	}
	rel, err := remotePath(pin.Path)
	if err != nil || rel == "." || rel != pin.Path || pinName(rel) != name {
		return errors.New("invalid V4 pin")
	}
	p.dir, err = nativePath(home, rel, false)
	if err != nil {
		return err
	}
	key, err := objectKey(p.dir)
	if err != nil {
		return err
	}
	if key != pin.Key {
		return errors.New("pinned directory was replaced")
	}
	return nil
}

func (c catalog) pin(ctx context.Context, home, path string, f item, mirror bool) error {
	if path == "." || !f.dir() {
		return errors.New("pin a project directory, not a file or all of My Drive")
	}
	base := filepath.Join(home, ".drivepair", "workspaces")
	if err := os.MkdirAll(base, 0700); err != nil {
		return err
	}
	lock, err := lockV4(base, "pins.lock")
	if err != nil {
		return err
	}
	defer lock.Close()
	entries, err := os.ReadDir(base)
	if err != nil {
		return err
	}
	for _, e := range entries {
		if !e.IsDir() || !strings.HasPrefix(e.Name(), "v4-") {
			continue
		}
		data, err := os.ReadFile(filepath.Join(base, e.Name(), "pin.json"))
		if os.IsNotExist(err) {
			continue
		}
		if err != nil {
			return err
		}
		var pin pinInfo
		if err = json.Unmarshal(data, &pin); err != nil {
			return err
		}
		if strings.HasPrefix(path+"/", pin.Path+"/") || strings.HasPrefix(pin.Path+"/", path+"/") {
			return fmt.Errorf("overlaps existing pin %q", pin.Path)
		}
	}
	name := pinName(path)
	dir, err := nativePath(home, path, true)
	if err != nil {
		return err
	}
	p := project{api: c.api, dir: dir, state: filepath.Join(base, name)}
	if err = os.Mkdir(p.state, 0700); err != nil {
		return err
	}
	if err = p.checkout(ctx, f.ID, mirror); err != nil {
		if _, e := os.Lstat(dir); os.IsNotExist(e) {
			_ = os.Remove(p.state)
		}
		return err
	}
	key, err := objectKey(dir)
	if err != nil {
		return err
	}
	if err = p.checkpoint("pin.json", pinInfo{Path: path, Key: key}); err != nil {
		return err
	}
	fmt.Println("Local copy ready; background uploads are OFF.")
	return nil
}

func v4(args []string) error {
	if len(args) == 0 {
		return errors.New(v4Usage)
	}
	action := args[0]
	flags := flag.NewFlagSet(action, flag.ContinueOnError)
	var refresh, mirror bool
	var offset, length int64
	if action == "ls" || action == "cat" {
		flags.BoolVar(&refresh, "refresh", false, "refresh Drive metadata")
	}
	if action == "pin" {
		flags.BoolVar(&mirror, "mirror", false, "enable remote moves and trash when syncing")
	}
	if action == "cat" {
		flags.Int64Var(&offset, "offset", 0, "start byte")
		flags.Int64Var(&length, "length", -1, "bytes to read, -1 to EOF")
	}
	if err := flags.Parse(args[1:]); err != nil {
		return err
	}
	if (action == "get" && flags.NArg() != 2) || (action != "get" && flags.NArg() != 1 && !(action == "ls" && flags.NArg() == 0)) {
		return errors.New(v4Usage)
	}
	path, err := remotePath(flags.Arg(0))
	if err != nil {
		return err
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return err
	}
	base := filepath.Join(home, ".drivepair")
	name := pinName(path)
	switch action {
	case "status", "push":
		return workspace([]string{action, name})
	case "start", "stop":
		p := project{state: filepath.Join(base, "workspaces", name)}
		op := "disable"
		if action == "start" {
			if err = p.loadPin(home, name); err != nil {
				return err
			}
			op = "enable"
		}
		unit := "drivepair-work@" + name + ".service"
		cmd := exec.Command("systemctl", "--user", op, "--now", unit)
		cmd.Stdout = os.Stdout
		cmd.Stderr = os.Stderr
		if err = cmd.Run(); err != nil {
			return err
		}
		if action == "start" {
			return exec.Command("systemctl", "--user", "is-active", "--quiet", unit).Run()
		}
		return nil
	case "ls", "cat", "get", "pin":
	default:
		return errors.New(v4Usage)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	api, err := driveClient(ctx, base, false)
	if err != nil {
		return err
	}
	// Scope persistent catalogs and cached content to the login, including the root alias.
	auth, err := os.ReadFile(filepath.Join(base, "auth.json"))
	if err != nil {
		return err
	}
	digest := sha256.Sum256(auth)
	c := catalog{api: api, dir: filepath.Join(base, "v4", fmt.Sprintf("%x", digest[:16])), refresh: refresh || action == "get" || action == "pin"}
	if err = os.MkdirAll(c.dir, 0700); err != nil {
		return err
	}
	f, err := c.resolve(ctx, path)
	if err != nil {
		return err
	}
	switch action {
	case "ls":
		return c.printDir(ctx, f, os.Stdout)
	case "cat":
		return c.stream(ctx, f, offset, length, os.Stdout)
	case "get":
		return api.download(ctx, f, flags.Arg(1))
	default:
		return c.pin(ctx, home, path, f, mirror)
	}
}
