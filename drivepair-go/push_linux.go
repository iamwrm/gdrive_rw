package main

import (
	"bytes"
	"context"
	"crypto/md5"
	"encoding/json"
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

// Directories use a zero stamp. Only explicit mirror checkouts propagate removals.
func (p *project) scan() (map[string]stamp, error) { return p.scanWatching(nil) }

func (p *project) scanWatching(w *notifier) (map[string]stamp, error) {
	current := make(map[string]stamp)
	err := filepath.WalkDir(p.dir, func(path string, entry fs.DirEntry, err error) error {
		if path != p.dir && errors.Is(err, fs.ErrNotExist) {
			return nil // build or editor temporary disappeared during the scan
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

type result struct {
	path string
	rec  record
	err  error
}

func (p *project) uploadBatch(ctx context.Context, batch []change, done func(string, error)) error {
	root, err := os.OpenRoot(p.dir)
	if err != nil {
		return err
	}
	defer root.Close()
	var uploads []change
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
			uploads = append(uploads, c)
		}
	}
	jobs := make(chan change, len(uploads))
	for _, c := range uploads {
		jobs <- c
	}
	close(jobs)
	results := make(chan result)
	var wg sync.WaitGroup
	for range min(4, len(uploads)) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for c := range jobs {
				if ctx.Err() != nil {
					return
				}
				f, err := p.send(ctx, root, c)
				results <- result{c.path, record{Remote: f, Local: c.local}, err}
			}
		}()
	}
	go func() { wg.Wait(); close(results) }()
	for r := range results {
		if r.err == nil {
			p.index[r.path] = r.rec
		}
		done(r.path, r.err)
	}
	if p.mirror() {
		for path, r := range p.index {
			if r.Key != "" {
				continue
			}
			// An atomic replacement during upload must not attach the wrong local identity.
			fi, e := os.Lstat(filepath.Join(p.dir, path))
			if e == nil && (r.Remote.dir() && fi.IsDir() || fi.Mode().IsRegular() && signature(fi) == r.Local) {
				r.Key, _ = objectKey(filepath.Join(p.dir, path))
				p.index[path] = r
			}
		}
	}
	if err = p.save(); err != nil {
		// Do not treat an in-memory acknowledgement as durable. Stop the
		// worker so systemd reloads the last committed index on restart.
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
		body, _ := json.Marshal(map[string]any{"name": name, "parents": []string{parent}, "mimeType": folder})
		err = p.api.request(ctx, "POST", files+"?fields="+fields, bytes.NewReader(body), map[string]string{"Content-Type": "application/json"}, decode(&f))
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
	const multipartLimit = 1 << 20
	small := c.local.Size <= multipartLimit
	var body io.Reader
	var sum string
	if small {
		data := make([]byte, c.local.Size)
		if _, err = io.ReadFull(src, data); err != nil {
			return item{}, err
		}
		sum = fmt.Sprintf("%x", md5.Sum(data))
		body = bytes.NewReader(data)
	} else {
		tmp, err := os.CreateTemp(p.state, "snapshot-")
		if err != nil {
			return item{}, err
		}
		defer tmp.Close()
		if err = os.Remove(tmp.Name()); err != nil {
			return item{}, err
		}
		// CoW where supported; ext4 falls back to one copy+hash pass.
		h := md5.New()
		if unix.IoctlFileClone(int(tmp.Fd()), int(src.Fd())) == nil {
			_, err = io.Copy(h, tmp)
		} else {
			_, err = io.CopyN(io.MultiWriter(tmp, h), src, c.local.Size)
		}
		if err != nil {
			return item{}, err
		}
		if _, err = tmp.Seek(0, io.SeekStart); err != nil {
			return item{}, err
		}
		sum = fmt.Sprintf("%x", h.Sum(nil))
		body = tmp
	}
	if !stable() {
		return item{}, syscall.EAGAIN
	}
	if c.old.ID != "" && c.old.MD5Checksum == sum {
		return c.old, nil
	}
	c.old.Name = filepath.Base(c.path)
	f, err := p.api.uploadSnapshot(ctx, c.old, c.parent, body, c.local.Size, sum, small)
	if errors.Is(err, syscall.EEXIST) || errors.Is(err, syscall.ESTALE) {
		// A crash after upload but before saving the index is idempotent.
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
