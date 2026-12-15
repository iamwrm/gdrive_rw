package main

import (
	"container/list"
	"context"
	"crypto/sha256"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"syscall"
	"time"
)

const MiB = 1 << 20

type block struct {
	path string
	size int64
}
type blockKey struct {
	id, version string
	start, end  int64
}
type hotBlock struct {
	key  blockKey
	el   *list.Element
	data []byte
}
type flight struct {
	done chan struct{}
	data []byte
	err  error
}
type cache struct {
	mu            sync.Mutex
	dir           string
	limit, used   int64
	lru           list.List
	index         map[string]*list.Element
	active        map[string]*flight
	workers       chan struct{}
	persistAccess bool
	hot           [4]hotBlock
}

func newCache(dir string, limit int64) (*cache, error) {
	c := &cache{dir: dir, limit: limit}
	return c, c.load()
}

func (c *cache) load() error {
	if err := os.MkdirAll(c.dir, 0700); err != nil {
		return err
	}
	entries, err := os.ReadDir(c.dir)
	if err != nil {
		return err
	}
	var old []os.FileInfo
	for _, p := range entries {
		switch filepath.Ext(p.Name()) {
		case ".tmp":
			os.Remove(filepath.Join(c.dir, p.Name()))
		case ".blk":
			st, err := p.Info()
			if err != nil {
				return err
			}
			if st.Mode().IsRegular() {
				old = append(old, st)
			}
		}
	}
	sort.Slice(old, func(i, j int) bool { return old[i].ModTime().Before(old[j].ModTime()) })
	c.index = make(map[string]*list.Element, len(old))
	c.active = make(map[string]*flight)
	c.workers = make(chan struct{}, 4)
	for _, st := range old {
		c.add(filepath.Join(c.dir, st.Name()), st.Size())
	}
	return c.trim(0)
}

func (c *cache) add(path string, n int64) {
	c.index[path] = c.lru.PushBack(block{path, n})
	c.used += n
}
func (c *cache) drop(el *list.Element) error {
	b := el.Value.(block)
	if e := os.Remove(b.path); e != nil && !os.IsNotExist(e) {
		return e
	}
	for i, h := range c.hot {
		if h.el == el {
			c.hot[i] = hotBlock{}
		}
	}
	c.lru.Remove(el)
	delete(c.index, b.path)
	c.used -= b.size
	return nil
}
func (c *cache) trim(n int64) error {
	for c.used+n > c.limit {
		if e := c.drop(c.lru.Front()); e != nil {
			return e
		}
	}
	return nil
}
func (c *cache) open(path string) (*os.File, error) {
	if c.index == nil {
		if st, err := os.Lstat(path); err == nil && st.Mode().IsRegular() {
			return os.Open(path)
		}
		return nil, c.load()
	}
	el := c.index[path]
	if el == nil {
		return nil, nil
	}
	file, err := os.Open(path)
	if err != nil {
		return nil, c.drop(el)
	}
	c.lru.MoveToBack(el)
	return file, nil
}

func (c *cache) store(path string, key blockKey, data []byte) {
	size := int64(len(data))
	if size > c.limit || c.trim(size) != nil {
		return
	}
	tmp := path + ".tmp"
	if os.WriteFile(tmp, data, 0600) != nil || os.Rename(tmp, path) != nil {
		os.Remove(tmp)
		return
	}
	c.add(path, size)
	if !c.persistAccess {
		copy(c.hot[1:], c.hot[:])
		c.hot[0] = hotBlock{key, c.lru.Back(), data}
	}
}

func (c *cache) part(ctx context.Context, d *drive, f item, start, end, pos int64, dst []byte) error {
	key := blockKey{f.ID, f.Version, start, end}
	c.mu.Lock()
	for _, h := range c.hot {
		if h.el != nil && h.key == key {
			c.lru.MoveToBack(h.el)
			c.mu.Unlock()
			copy(dst, h.data[pos:])
			return nil
		}
	}
	name := fmt.Sprintf("%s:%s:%d:%d", f.ID, f.Version, start, end)
	path := filepath.Join(c.dir, fmt.Sprintf("%x.blk", sha256.Sum256([]byte(name))))
	if file, err := c.open(path); file != nil || err != nil {
		c.mu.Unlock()
		if err != nil {
			return err
		}
		defer file.Close()
		if c.persistAccess {
			now := time.Now()
			_ = os.Chtimes(path, now, now)
		}
		_, err = file.ReadAt(dst, pos)
		return err
	}
	a := c.active[path]
	if a == nil {
		a = &flight{done: make(chan struct{})}
		c.active[path] = a
		c.mu.Unlock()
		select {
		case c.workers <- struct{}{}:
			a.data, a.err = d.chunk(ctx, f, start, end)
			<-c.workers
		case <-ctx.Done():
			a.err = ctx.Err()
		}
		c.mu.Lock()
		delete(c.active, path)
		if a.err == nil {
			c.store(path, key, a.data)
		}
		close(a.done)
		c.mu.Unlock()
	} else {
		c.mu.Unlock()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-a.done:
		}
	}
	if a.err == nil {
		copy(dst, a.data[pos:])
	}
	return a.err
}

func (c *cache) read(ctx context.Context, d *drive, f item, off int64, dst []byte) (int, error) {
	if off < 0 {
		return 0, syscall.EINVAL
	}
	n := 0
	for off < f.Size && n < len(dst) {
		start := off / MiB * MiB
		end := min(f.Size, start+MiB)
		take := min(int(end-off), len(dst)-n)
		if take <= 0 {
			return n, io.ErrUnexpectedEOF
		}
		if e := c.part(ctx, d, f, start, end, off-start, dst[n:n+take]); e != nil {
			return n, e
		}
		off += int64(take)
		n += take
	}
	return n, nil
}

func (c *cache) writeRange(ctx context.Context, d *drive, f item, off, end int64, out io.Writer) error {
	buf := make([]byte, min(MiB, end-off))
	for off < end {
		n, err := c.read(ctx, d, f, off, buf[:min(end-off, MiB-off%MiB)])
		if err != nil {
			return err
		}
		if n == 0 {
			return io.ErrUnexpectedEOF
		}
		written, err := out.Write(buf[:n])
		if err != nil {
			return err
		}
		if written != n {
			return io.ErrShortWrite
		}
		off += int64(n)
	}
	return nil
}
