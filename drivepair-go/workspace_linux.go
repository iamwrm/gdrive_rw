package main

import (
	"context"
	"crypto/md5"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"syscall"
	"time"

	"golang.org/x/oauth2"
	"golang.org/x/sys/unix"
)

const workUsage = "usage: drivepair workspace checkout NAME {FOLDER_ID|/path/from/MyDrive} [--mirror] | workspace {watch|push|status} NAME"

type stamp struct {
	Inode              uint64
	Size, Mtime, Ctime int64
}

func signature(fi os.FileInfo) stamp {
	s := fi.Sys().(*syscall.Stat_t)
	return stamp{s.Ino, fi.Size(), fi.ModTime().UnixNano(), s.Ctim.Nano()}
}

type record struct {
	Key    string `json:",omitempty"`
	Remote item
	Local  stamp
}

type project struct {
	api        *drive
	dir, state string
	index      map[string]record
}

func lockFile(dir, name string, flags int) (*os.File, error) {
	f, err := os.OpenFile(filepath.Join(dir, name), os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, err
	}
	if err = syscall.Flock(int(f.Fd()), flags); err != nil {
		f.Close()
		return nil, err
	}
	return f, nil
}

func workspace(args []string) error {
	if len(args) < 2 || !regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_.-]*$`).MatchString(args[1]) {
		return errors.New(workUsage)
	}
	action, name := args[0], args[1]
	mirror := action == "checkout" && len(args) == 4 && args[3] == "--mirror"
	if mirror {
		args = args[:3]
	}
	switch action {
	case "checkout":
		if len(args) != 3 || args[2] == "root" || (!strings.HasPrefix(args[2], "/") && !regexp.MustCompile(`^[a-zA-Z0-9_-]+$`).MatchString(args[2])) {
			return errors.New(workUsage)
		}
	case "watch", "push", "status":
		if len(args) != 2 {
			return errors.New(workUsage)
		}
	default:
		return errors.New(workUsage)
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return err
	}
	base := filepath.Join(home, ".drivepair")
	p := project{dir: filepath.Join(home, "DriveWork", name), state: filepath.Join(base, "workspaces", name)}
	if strings.HasPrefix(name, "v4-") && len(name) == 35 {
		if action == "checkout" {
			return errors.New("reserved V4 workspace name")
		}
		if err := p.loadPin(home, name); err != nil {
			return err
		}
	}
	if err := os.MkdirAll(p.state, 0700); err != nil {
		return err
	}
	if action != "status" {
		lock, err := lockFile(p.state, "lock", syscall.LOCK_EX|syscall.LOCK_NB)
		if err != nil {
			return fmt.Errorf("lock workspace: %w", err)
		}
		defer lock.Close()
	}
	data, err := os.ReadFile(filepath.Join(p.state, "index.json"))
	if action == "checkout" {
		if !os.IsNotExist(err) {
			return errors.New("workspace state already exists or is inaccessible")
		}
	} else {
		if err != nil {
			return err
		}
		if err := json.Unmarshal(data, &p.index); err != nil {
			return err
		}
		if !p.index["."].Remote.dir() {
			return errors.New("invalid workspace index")
		}
	}
	if action == "status" {
		return p.status()
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	p.api, err = driveClient(ctx, base, true)
	if err != nil {
		return err
	}
	if action == "checkout" {
		return p.checkout(ctx, args[2], mirror)
	}
	if action == "push" {
		return p.push(ctx)
	}
	return p.watch(ctx)
}

func driveClient(ctx context.Context, base string, write bool) (*drive, error) {
	data, err := os.ReadFile(filepath.Join(base, "auth.json"))
	if err != nil {
		return nil, err
	}
	var c credentials
	if json.Unmarshal(data, &c) != nil || c.Refresh == "" || c.ID == "" || c.Secret == "" {
		return nil, errors.New("invalid credentials, run login")
	}
	if write && c.ReadOnly {
		return nil, errors.New("read-only authorization; login with --allow-write to enable writes")
	}
	conf := c.config()
	client := conf.Client(context.WithValue(ctx, oauth2.HTTPClient, &http.Client{Timeout: 30 * time.Second}), &oauth2.Token{RefreshToken: c.Refresh})
	client.Timeout = 30 * time.Minute
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	return &drive{client, host, make(chan struct{}, 8)}, nil
}

func (p *project) save() error { return p.checkpoint("index.json", p.index) }

func ignored(name string) bool {
	switch name {
	case ".git", ".venv", ".env", ".env.local", "__pycache__", ".pytest_cache", ".mypy_cache", ".DS_Store":
		return true
	}
	if strings.HasPrefix(name, ".") && len(name) >= 5 && name[len(name)-4:len(name)-1] == ".sw" {
		return true
	}
	for _, suffix := range []string{"~", ".pyc", ".o", ".aux", ".fls", ".fdb_latexmk", ".synctex.gz"} {
		if strings.HasSuffix(name, suffix) {
			return true
		}
	}
	return false
}

func (p *project) checkout(ctx context.Context, id string, mirror bool) error {
	if _, err := os.Lstat(p.dir); !os.IsNotExist(err) {
		return errors.New("checkout requires an unused local path")
	}
	if strings.HasPrefix(id, "/") {
		parts := strings.Split(strings.Trim(id, "/"), "/")
		id = "root"
		for _, name := range parts {
			if name == "" || name == "." || name == ".." {
				return errors.New("expected a path to a project folder")
			}
			entries, err := p.api.list(ctx, id, name)
			if err != nil {
				return err
			}
			f := entries[name]
			if !f.dir() || f.ID == "" {
				return fmt.Errorf("missing or ambiguous folder %q", name)
			}
			id = f.ID
		}
	}
	root, err := p.api.meta(ctx, id)
	if err != nil {
		return err
	}
	if !root.dir() || len(root.Parents) == 0 {
		return errors.New("choose a project folder, not a Drive root")
	}
	parent := filepath.Dir(p.dir)
	if err = os.MkdirAll(parent, 0700); err != nil {
		return err
	}
	tmp, err := os.MkdirTemp(parent, ".checkout-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(tmp)
	p.index = map[string]record{".": {Remote: root}}
	if err = p.fetch(ctx, tmp, root.ID); err != nil {
		return err
	}
	if mirror {
		for path, r := range p.index {
			r.Key, err = objectKey(filepath.Join(tmp, path))
			if err != nil {
				return err
			}
			p.index[path] = r
		}
	}
	if err = os.Rename(tmp, p.dir); err != nil {
		return err
	}
	if err = p.save(); err != nil {
		return err
	}
	fmt.Printf("Checked out %d entries to %s\n", len(p.index)-1, p.dir)
	return nil
}

func (p *project) enumerate(ctx context.Context, base, rel, id string) error {
	entries, err := p.api.list(ctx, id, "")
	if err != nil {
		return err
	}
	for name, f := range entries {
		if ignored(name) {
			continue
		}
		if f.ID == "" || !f.visible() || name != f.Name {
			return fmt.Errorf("unsupported or duplicate entry %q under %s", name, rel)
		}
		path := filepath.Join(rel, name)
		local := filepath.Join(base, path)
		if f.dir() {
			if err = os.Mkdir(local, 0700); err != nil {
				return err
			}
			p.index[path] = record{Remote: f}
			if err = p.enumerate(ctx, base, path, f.ID); err != nil {
				return err
			}
			continue
		}
		p.index[path] = record{Remote: f}
	}
	return nil
}

func reserve(dir string, size int64) error {
	var stat unix.Statfs_t
	if err := unix.Statfs(dir, &stat); err != nil {
		return err
	}
	if size < 0 || size > int64(stat.Bavail)*int64(stat.Bsize)-1024*MiB {
		return fmt.Errorf("need %d bytes plus 1 GiB free reserve: %w", size, syscall.ENOSPC)
	}
	return nil
}

func parallel(n int, run func(int)) {
	var wg sync.WaitGroup
	wg.Add(n)
	for i := range n {
		go func() {
			defer wg.Done()
			run(i)
		}()
	}
	wg.Wait()
}

func transferFiles[T any](ctx context.Context, jobs <-chan T, transfer func(T)) {
	parallel(min(4, len(jobs)), func(int) {
		for job := range jobs {
			if ctx.Err() != nil {
				return
			}
			transfer(job)
		}
	})
}

func (p *project) fetch(ctx context.Context, base, id string) error {
	if err := p.enumerate(ctx, base, ".", id); err != nil {
		return err
	}
	var total int64
	type job struct {
		path string
		file item
	}
	jobs := make(chan job, len(p.index))
	for path, r := range p.index {
		if r.Remote.dir() {
			continue
		}
		if r.Remote.Size < 0 || r.Remote.MD5Checksum == "" {
			return fmt.Errorf("missing size or checksum for %q", path)
		}
		total += r.Remote.Size
		jobs <- job{path, r.Remote}
	}
	close(jobs)
	if err := reserve(base, total); err != nil {
		return err
	}
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	transferFiles(ctx, jobs, func(j job) {
		if err := p.api.download(ctx, j.file, filepath.Join(base, j.path)); err != nil {
			cancel(fmt.Errorf("download %q: %w", j.path, err))
		}
	})
	if err := context.Cause(ctx); err != nil {
		return err
	}
	for path, r := range p.index {
		if r.Remote.dir() {
			continue
		}
		fi, err := os.Stat(filepath.Join(base, path))
		if err != nil {
			return err
		}
		r.Local = signature(fi)
		p.index[path] = r
	}
	return nil
}

func (d *drive) download(ctx context.Context, f item, path string) error {
	if !f.visible() || f.dir() || f.ID == "" || f.MD5Checksum == "" || f.Size < 0 {
		return syscall.ENOTSUP
	}
	if _, err := os.Lstat(path); !os.IsNotExist(err) {
		return fmt.Errorf("destination exists or inaccessible: %q", path)
	}
	dir := filepath.Dir(path)
	if err := reserve(dir, f.Size); err != nil {
		return err
	}
	out, err := os.CreateTemp(dir, ".dp-download-")
	if err != nil {
		return err
	}
	defer os.Remove(out.Name())
	h := md5.New()
	var n int64
	err = d.request(ctx, "GET", files+"/"+url.PathEscape(f.ID)+"?alt=media", nil, nil, func(res *http.Response) error {
		var e error
		n, e = io.Copy(io.MultiWriter(out, h), io.LimitReader(res.Body, f.Size+1))
		return e
	})
	if err = errors.Join(err, out.Close()); err != nil {
		return err
	}
	if n != f.Size || fmt.Sprintf("%x", h.Sum(nil)) != f.MD5Checksum {
		return fmt.Errorf("checksum mismatch: %s", f.Name)
	}
	return unix.Renameat2(unix.AT_FDCWD, out.Name(), unix.AT_FDCWD, path, unix.RENAME_NOREPLACE)
}
