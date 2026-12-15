package main

import (
	"context"
	"encoding/json"
	"fmt"
	"github.com/hanwen/go-fuse/v2/fs"
	"github.com/hanwen/go-fuse/v2/fuse"
	"os"
	"sync"
	"syscall"
	"time"
)

type handle struct {
	mu              sync.Mutex
	node            *node
	f               item
	edit            *os.File
	writable, dirty bool
}

func (n *node) Open(ctx context.Context, flags uint32) (fs.FileHandle, uint32, syscall.Errno) {
	if flags&syscall.O_ACCMODE != syscall.O_RDONLY {
		n.v.edits.Lock()
		defer n.v.edits.Unlock()
	}
	return n.open(ctx, flags)
}

// Writable opens, including Create, hold edits until the writer is registered.
func (n *node) open(ctx context.Context, flags uint32) (fs.FileHandle, uint32, syscall.Errno) {
	write := flags&syscall.O_ACCMODE != syscall.O_RDONLY
	if write && n.v.maxWrite == 0 {
		return nil, 0, syscall.EROFS
	}
	f, e := n.info(ctx)
	if e != nil {
		return nil, 0, errno(e)
	}
	if f.dir() {
		return nil, 0, syscall.EISDIR
	}
	h := &handle{node: n, f: f, writable: write}
	n.v.mu.Lock()
	if n.v.writer != nil && (write || n.v.writer == n) {
		n.v.mu.Unlock()
		return nil, 0, syscall.EBUSY
	}
	if write {
		n.mu.Lock()
		n.writing = true
		n.staged = f.Size
		n.mu.Unlock()
		n.v.writer = n
	}
	n.v.mu.Unlock()
	if write && flags&syscall.O_TRUNC != 0 {
		if e = h.resize(ctx, 0); e != nil {
			h.Release(ctx)
			return nil, 0, errno(e)
		}
	}
	return h, fuse.FOPEN_DIRECT_IO, 0
}
func (h *handle) Read(ctx context.Context, dst []byte, off int64) (fuse.ReadResult, syscall.Errno) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.edit != nil {
		return fuse.ReadResultFd(h.edit.Fd(), off, len(dst)), 0
	}
	n, e := h.node.v.cache.read(ctx, h.node.v.api, h.f, off, dst)
	if e != nil {
		return nil, errno(e)
	}
	return fuse.ReadResultData(dst[:n]), 0
}
func (h *handle) stage(ctx context.Context, keep int64) error {
	if !h.writable {
		return syscall.EBADF
	}
	if h.edit != nil {
		return nil
	}
	v := h.node.v
	if keep > v.maxWrite {
		return syscall.EFBIG
	}
	file, e := os.CreateTemp(v.home, "change-*")
	if e != nil {
		return e
	}
	defer func() {
		if h.edit == nil {
			file.Close()
			os.Remove(file.Name())
			os.Remove(file.Name() + ".json")
		}
	}()
	b := make([]byte, min(keep, MiB))
	for off := int64(0); off < keep; {
		n, e := v.cache.read(ctx, v.api, h.f, off, b[:min(MiB, keep-off)])
		if e != nil {
			return e
		}
		if n == 0 {
			return syscall.EIO
		}
		if _, e = file.Write(b[:n]); e != nil {
			return e
		}
		off += int64(n)
	}
	meta, _ := json.Marshal(map[string]any{"original": h.f, "parent": h.node.parent})
	if e = os.WriteFile(file.Name()+".json", meta, 0600); e != nil {
		return e
	}
	h.edit = file
	return nil
}
func (h *handle) resize(ctx context.Context, size int64) error {
	if size < 0 || size > h.node.v.maxWrite {
		return syscall.EFBIG
	}
	if e := h.stage(ctx, min(size, h.f.Size)); e != nil {
		return e
	}
	if e := h.edit.Truncate(size); e != nil {
		return e
	}
	h.dirty = true
	h.node.mu.Lock()
	h.node.staged = size
	h.node.mu.Unlock()
	return nil
}
func (h *handle) Write(ctx context.Context, data []byte, off int64) (uint32, syscall.Errno) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if off < 0 || off > h.node.v.maxWrite-int64(len(data)) {
		return 0, syscall.EFBIG
	}
	if e := h.stage(ctx, h.f.Size); e != nil {
		return 0, errno(e)
	}
	n, e := h.edit.WriteAt(data, off)
	if n > 0 {
		h.dirty = true
		h.node.mu.Lock()
		h.node.staged = max(h.node.staged, off+int64(n))
		h.node.mu.Unlock()
	}
	return uint32(n), errno(e)
}
func (h *handle) Flush(ctx context.Context) syscall.Errno {
	h.mu.Lock()
	defer h.mu.Unlock()
	if !h.dirty {
		return 0
	}
	if e := h.edit.Sync(); e != nil {
		return errno(e)
	}
	n := h.node
	defer n.v.dirs.Delete(n.parent)
	f, e := n.v.api.upload(ctx, h.f, n.parent, h.edit)
	if e != nil {
		fmt.Fprintln(os.Stderr, "Unsent data retained at", h.edit.Name())
		return errno(e)
	}
	h.f = f
	h.dirty = false
	n.mu.Lock()
	n.f = f
	n.expires = time.Now().Add(n.v.ttl)
	n.mu.Unlock()
	return 0
}
func (h *handle) Fsync(ctx context.Context, flags uint32) syscall.Errno { return h.Flush(ctx) }
func (h *handle) Release(ctx context.Context) syscall.Errno {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.edit != nil {
		h.edit.Close()
		if !h.dirty {
			os.Remove(h.edit.Name())
			os.Remove(h.edit.Name() + ".json")
		} else {
			fmt.Fprintln(os.Stderr, "Recover unsent edits from", h.edit.Name())
		}
	}
	if h.writable {
		n := h.node
		n.v.mu.Lock()
		n.mu.Lock()
		n.writing = false
		if h.dirty {
			n.expires = time.Time{}
		}
		n.mu.Unlock()
		n.v.writer = nil
		n.v.mu.Unlock()
	}
	return 0
}
func (n *node) Setattr(ctx context.Context, file fs.FileHandle, in *fuse.SetAttrIn, out *fuse.AttrOut) syscall.Errno {
	size, ok := in.GetSize()
	if !ok {
		return syscall.ENOTSUP
	}
	if n.v.maxWrite == 0 {
		return syscall.EROFS
	}
	own := file == nil
	if own {
		f, _, e := n.Open(ctx, syscall.O_WRONLY)
		if e != 0 {
			return e
		}
		file = f
		defer file.(*handle).Release(ctx)
	}
	h := file.(*handle)
	h.mu.Lock()
	e := h.resize(ctx, int64(size))
	h.mu.Unlock()
	if e != nil {
		return errno(e)
	}
	if own {
		if code := h.Flush(ctx); code != 0 {
			return code
		}
	}
	return n.Getattr(ctx, file, out)
}
