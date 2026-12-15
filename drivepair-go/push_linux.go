package main

import (
	"bytes"
	"context"
	"crypto/md5"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"sync"
	"syscall"

	"golang.org/x/sys/unix"
)

func (p *project) scan() (map[string]stamp, error) { return p.scanWatching(nil) }

func (p *project) scanWatching(w *notifier) (map[string]stamp, error) {
	current := make(map[string]stamp)
	err := filepath.WalkDir(p.dir, func(path string, entry fs.DirEntry, err error) error {
		if path != p.dir && errors.Is(err, fs.ErrNotExist) {
			return nil
		}
		if err != nil {
			return err
		}
		if path == p.dir {
			if !entry.IsDir() {
				return errors.New("workspace is not a directory")
			}
			return w.add(path, ".")
		}
		if ignored(entry.Name()) {
			if entry.IsDir() {
				return filepath.SkipDir
			}
			return nil
		}
		rel, err := filepath.Rel(p.dir, path)
		if err != nil {
			return err
		}
		if entry.IsDir() {
			current[rel] = stamp{}
			return w.add(path, rel)
		}
		if !entry.Type().IsRegular() {
			return nil
		}
		info, err := entry.Info()
		if errors.Is(err, fs.ErrNotExist) {
			return nil
		}
		if err != nil {
			return err
		}
		current[rel] = signature(info)
		return nil
	})
	return current, err
}

func (p *project) status() error {
	local, err := p.scan()
	if err != nil {
		return err
	}
	q, err := p.loadQueue()
	if err != nil {
		return err
	}
	pending, retained := 0, 0
	for path, s := range local {
		if rec, ok := p.index[path]; !ok || rec.Local != s {
			if job, ok := q.jobs[path]; ok && job.Local == s && job.Attempts > 0 {
				fmt.Printf("pending %q (attempts %d, retry %s, %s)\n", path, job.Attempts, job.Due.Format("15:04:05"), job.LastError)
			} else {
				fmt.Printf("pending %q\n", path)
			}
			pending++
		}
	}
	for path := range p.index {
		if _, ok := local[path]; !ok && path != "." {
			if p.mirror() {
				fmt.Printf("pending move/trash %q\n", path)
				pending++
			} else {
				retained++
			}
		}
	}
	fmt.Printf("%d local, %d pending, %d retained remotely\n", len(local), pending, retained)
	return nil
}

var errCheckpoint = errors.New("cannot save workspace index")

type change struct {
	path, parent string
	old          item
	local        stamp
}

func (p *project) uploadBatch(ctx context.Context, batch []change, done func(string, error)) error {
	root, err := os.OpenRoot(p.dir)
	if err != nil {
		return err
	}
	defer root.Close()
	jobs := make(chan change, len(batch))
	for _, c := range batch {
		if c.old.ID != "" && c.old.dir() != (c.local == (stamp{})) {
			done(c.path, errors.New("changed file type"))
			continue
		}
		parent, err := p.folder(ctx, filepath.Dir(c.path))
		if err != nil {
			done(c.path, err)
			continue
		}
		if c.local == (stamp{}) {
			_, err = p.folder(ctx, c.path)
			done(c.path, err)
		} else {
			c.parent = parent
			jobs <- c
		}
	}
	close(jobs)
	var mu sync.Mutex
	transferFiles(ctx, jobs, func(c change) {
		f, err := p.send(ctx, root, c)
		mu.Lock()
		defer mu.Unlock()
		if err == nil {
			p.index[c.path] = record{Remote: f, Local: c.local}
		}
		done(c.path, err)
	})
	if p.mirror() {
		for path, r := range p.index {
			if r.Key != "" {
				continue
			}
			fi, e := os.Lstat(filepath.Join(p.dir, path))
			if e == nil && (r.Remote.dir() && fi.IsDir() || fi.Mode().IsRegular() && signature(fi) == r.Local) {
				r.Key, _ = objectKey(filepath.Join(p.dir, path))
				p.index[path] = r
			}
		}
	}
	if err = p.save(); err != nil {
		return fmt.Errorf("%w: %w", errCheckpoint, err)
	}
	return ctx.Err()
}

func (p *project) folder(ctx context.Context, path string) (string, error) {
	if rec, ok := p.index[path]; ok {
		if !rec.Remote.dir() {
			return "", syscall.ENOTDIR
		}
		return rec.Remote.ID, nil
	}
	parent, err := p.folder(ctx, filepath.Dir(path))
	if err != nil {
		return "", err
	}
	name := filepath.Base(path)
	m, err := p.api.list(ctx, parent, name)
	if err != nil {
		return "", err
	}
	f, ok := m[name]
	if !ok {
		f, err = p.api.mkdir(ctx, parent, name, "")
		if err != nil {
			return "", err
		}
	}
	if !f.dir() || f.ID == "" {
		return "", fmt.Errorf("folder collision: %q", path)
	}
	p.index[path] = record{Remote: f}
	return f.ID, nil
}

func snapshot(dir string, src *os.File, size int64, inline []byte) (io.Reader, string, error) {
	if size <= MiB {
		if src != nil {
			inline = make([]byte, size)
			if _, err := io.ReadFull(src, inline); err != nil {
				return nil, "", err
			}
		}
		return bytes.NewReader(inline), fmt.Sprintf("%x", md5.Sum(inline)), nil
	}
	tmp, err := os.CreateTemp(dir, "snapshot-")
	if err != nil {
		return nil, "", err
	}
	h := md5.New()
	if err = os.Remove(tmp.Name()); err == nil {
		if unix.IoctlFileClone(int(tmp.Fd()), int(src.Fd())) == nil {
			var n int64
			if n, err = io.Copy(h, tmp); err == nil && n != size {
				err = syscall.EAGAIN
			}
		} else {
			_, err = io.CopyN(io.MultiWriter(tmp, h), src, size)
		}
	}
	if err == nil {
		_, err = tmp.Seek(0, io.SeekStart)
	}
	if err != nil {
		tmp.Close()
		return nil, "", err
	}
	return tmp, fmt.Sprintf("%x", h.Sum(nil)), nil
}

func (p *project) send(ctx context.Context, root *os.Root, c change) (item, error) {
	src, err := root.OpenFile(c.path, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if err != nil {
		return item{}, err
	}
	defer src.Close()
	stable := func() bool {
		fi, e := root.Lstat(c.path)
		return e == nil && fi.Mode().IsRegular() && signature(fi) == c.local
	}
	if !stable() {
		return item{}, syscall.EAGAIN
	}
	fi, err := src.Stat()
	if err != nil {
		return item{}, err
	}
	if !fi.Mode().IsRegular() || signature(fi) != c.local {
		return item{}, syscall.EAGAIN
	}
	body, sum, err := snapshot(p.state, src, c.local.Size, nil)
	if err != nil {
		return item{}, err
	}
	if tmp, ok := body.(*os.File); ok {
		defer tmp.Close()
	}
	if !stable() {
		return item{}, syscall.EAGAIN
	}
	if c.old.ID != "" && c.old.MD5Checksum == sum {
		return c.old, nil
	}
	c.old.Name = filepath.Base(c.path)
	f, err := p.api.uploadReserved(ctx, c.old, c.parent, body, c.local.Size, sum, c.local.Size <= MiB, "")
	if errors.Is(err, syscall.EEXIST) || errors.Is(err, syscall.ESTALE) {
		m, e := p.api.list(ctx, c.parent, c.old.Name)
		if e != nil {
			return item{}, e
		}
		remote := m[c.old.Name]
		if remote.ID != "" && (c.old.ID == "" || c.old.ID == remote.ID) && remote.MD5Checksum == sum {
			return remote, nil
		}
	}
	return f, err
}
