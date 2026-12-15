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
}

func newCache(dir string, limit int64) (*cache, error) {
	if e := os.MkdirAll(dir, 0700); e != nil {
		return nil, e
	}
	c := &cache{dir: dir, limit: limit, index: map[string]*list.Element{}, active: map[string]*flight{}, workers: make(chan struct{}, 4)}
	entries, e := os.ReadDir(dir)
	if e != nil {
		return nil, e
	}
	var old []os.FileInfo
	for _, p := range entries {
		if filepath.Ext(p.Name()) == ".tmp" {
			os.Remove(filepath.Join(dir, p.Name()))
			continue
		}
		if filepath.Ext(p.Name()) != ".blk" || !p.Type().IsRegular() {
			continue
		}
		st, e := p.Info()
		if e != nil {
			return nil, e
		}
		old = append(old, st)
	}
	sort.Slice(old, func(i, j int) bool { return old[i].ModTime().Before(old[j].ModTime()) })
	for _, st := range old {
		c.add(filepath.Join(dir, st.Name()), st.Size())
	}
	return c, c.trim(0)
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
func (c *cache) part(ctx context.Context, d *drive, f item, start, end, pos int64, dst []byte) error {
	path := filepath.Join(c.dir, fmt.Sprintf("%x.blk", sha256.Sum256([]byte(fmt.Sprintf("%s:%s:%d:%d", f.ID, f.Version, start, end)))))
	c.mu.Lock()
	if el := c.index[path]; el != nil {
		file, e := os.Open(path)
		if e == nil {
			c.lru.MoveToBack(el)
			if c.persistAccess {
				now := time.Now()
				_ = os.Chtimes(el.Value.(block).path, now, now)
			}
			c.mu.Unlock()
			defer file.Close()
			_, e = file.ReadAt(dst, pos)
			return e
		}
		if e = c.drop(el); e != nil {
			c.mu.Unlock()
			return e
		}
	}
	if a := c.active[path]; a != nil {
		c.mu.Unlock()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-a.done:
		}
		if a.err == nil {
			copy(dst, a.data[pos:])
		}
		return a.err
	}
	a := &flight{done: make(chan struct{})}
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
	defer c.mu.Unlock()
	defer close(a.done)
	delete(c.active, path)
	if a.err != nil {
		return a.err
	}
	if end-start <= c.limit {
		tmp := path + ".tmp"
		if e := c.trim(end - start); e == nil {
			if os.WriteFile(tmp, a.data, 0600) == nil && os.Rename(tmp, path) == nil {
				c.add(path, end-start)
			} else {
				os.Remove(tmp)
			}
		}
	}
	copy(dst, a.data[pos:])
	return nil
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
