package main

import (
	"context"
	"math"
	"os"
	"path/filepath"
	"syscall"

	"github.com/hanwen/go-fuse/v2/fuse"
)

// New files start inline. Non-nil (even empty) means the journal is
// authoritative. Inline slices are immutable: an uploader can pin a version
// without holding mu while hashing it or talking to Drive.
const (
	pairInlineLimit  = 16 << 10
	pairInlineBudget = 4 << 20
)

func (e *pairEntry) blob() bool { return e.Cached && e.Inline == nil }

type pairHandle struct {
	p            *pairStore
	e            *pairEntry
	write, dsync bool
	synced       uint64 // generation covered by an explicit inline fsync
}

func (p *pairStore) handle(e *pairEntry, flags uint32) (*pairHandle, error) {
	// All handles refer to one inode, even across spill and unlink. Positional
	// writes use the kernel's offset, never O_APPEND on the backing file.
	if e.Inline == nil && e.file == nil {
		f, err := os.OpenFile(p.blob(e.Ino), os.O_RDWR, 0)
		if err != nil {
			return nil, err
		}
		e.file = f
	}
	e.opened++
	return &pairHandle{p: p, e: e, write: flags&syscall.O_ACCMODE != syscall.O_RDONLY, dsync: flags&syscall.O_DSYNC != 0}, nil
}

func (h *pairHandle) Release(ctx context.Context) syscall.Errno {
	p, e := h.p, h.e
	p.mu.Lock()
	defer p.mu.Unlock()
	e.opened--
	if e.opened != 0 {
		return 0
	}
	if p.Nodes[e.Ino] != e {
		p.inline -= len(e.Inline)
	}
	if f := e.file; f != nil {
		e.file = nil
		return errno(f.Close())
	}
	return 0
}

func (h *pairHandle) Read(ctx context.Context, buf []byte, off int64) (fuse.ReadResult, syscall.Errno) {
	if off < 0 {
		return nil, syscall.EINVAL
	}
	h.p.mu.Lock()
	data, f := h.e.Inline, h.e.file
	h.p.mu.Unlock()
	if data != nil {
		data = data[min(int64(len(data)), off):]
		return fuse.ReadResultData(data[:min(len(data), len(buf))]), 0
	}
	// The handle pins the shared blob fd until Release. Linux can splice
	// from it directly; go-fuse falls back to pread for short reads.
	return fuse.ReadResultFd(f.Fd(), off, len(buf)), 0
}

func (p *pairStore) fitsInline(e *pairEntry, size int64) bool {
	return size >= 0 && size <= pairInlineLimit && p.inline-len(e.Inline)+int(size) <= pairInlineBudget
}

// Crossing either limit is one-way. The blob and directory must be durable
// before a record can refer to them. If interrupted, the prior inline version
// wins and the next spill can replace the unreferenced file.
func (p *pairStore) spill(e *pairEntry) error {
	dir := filepath.Join(p.state, "data")
	f, err := os.CreateTemp(dir, ".spill-")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	linked := p.Nodes[e.Ino] == e
	p.mu.Unlock()
	if _, err = f.Write(e.Inline); err == nil && linked {
		err = f.Sync()
		if err == nil {
			err = os.Rename(f.Name(), p.blob(e.Ino))
		}
		if err == nil {
			err = pairSync(dir)
		}
	}
	p.mu.Lock()
	if err != nil {
		f.Close()
		return err
	}
	if e.opened != 0 {
		e.file = f
	} else if err := f.Close(); err != nil {
		return err
	}
	p.inline -= len(e.Inline)
	e.Inline = nil
	return nil
}

// For inline writes the caller chooses the reply barrier. Only a blob
// needs its intent forced under writer, before changing external bytes.
func (p *pairStore) prepare(e *pairEntry, size int64, data []byte, off int64) (bool, error) {
	if p.failure != nil {
		return false, p.failure
	}
	spilling := e.Inline != nil && !p.fitsInline(e, size)
	if spilling {
		if err := p.spill(e); err != nil {
			return false, err
		}
	}
	wasDirty := e.Dirty
	p.changed(e)
	intent := spilling || (!wasDirty && e.Dirty)
	if e.Inline != nil {
		b := make([]byte, size)
		copy(b, e.Inline)
		copy(b[off:], data)
		p.inline += len(b) - len(e.Inline)
		e.Inline, e.size = b, size
	} else if intent && p.Nodes[e.Ino] == e {
		return false, p.commit(edits(e))
	}
	return intent, nil
}

func (h *pairHandle) Write(ctx context.Context, data []byte, off int64) (uint32, syscall.Errno) {
	if !h.write {
		return 0, syscall.EBADF
	}
	if off < 0 || off > math.MaxInt64-int64(len(data)) {
		return 0, syscall.EINVAL
	}
	p, e := h.p, h.e
	defer p.begin().end()
	intent, err := p.prepare(e, max(e.size, off+int64(len(data))), data, off)
	if err != nil {
		return 0, errno(err)
	}
	if e.Inline != nil {
		if p.Nodes[e.Ino] == e {
			err = p.record(false, edits(e))
			if err == nil && (intent || h.dsync) {
				err = h.syncInline(true)
			}
		}
		if err != nil {
			return 0, errno(err)
		}
		return uint32(len(data)), 0
	}
	p.mu.Unlock()
	n, err := e.file.WriteAt(data, off)
	if err == nil && h.dsync {
		err = e.file.Sync()
	}
	p.mu.Lock()
	if n > 0 {
		e.size = max(e.size, off+int64(n))
	}
	return uint32(n), errno(err)
}

func (h *pairHandle) Flush(ctx context.Context) syscall.Errno {
	if !h.write {
		return 0
	}
	return h.sync(h.dsync)
}

func (h *pairHandle) Fsync(ctx context.Context, flags uint32) syscall.Errno {
	return h.sync(true)
}

func (h *pairHandle) sync(required bool) syscall.Errno {
	p := h.p
	p.begin()
	f := h.e.file
	if f == nil || p.failure != nil {
		defer p.end()
		return errno(h.syncInline(required))
	}
	p.end()
	return errno(f.Sync())
}

// A close following a forced write needn't wait on unrelated inodes.
// Capture the generation before the barrier releases both locks.
func (h *pairHandle) syncInline(required bool) error {
	gen := h.e.generation
	if !required && gen != 0 && gen == h.synced {
		return h.p.failure
	}
	err := h.p.barrier(required)
	if err == nil && required {
		h.synced = gen
	}
	return err
}

func (p *pairStore) truncate(e *pairEntry, h *pairHandle, size int64) error {
	intent, err := p.prepare(e, size, nil, 0)
	if err != nil {
		return err
	}
	if e.Inline != nil {
		if p.Nodes[e.Ino] != e {
			return nil
		}
		return p.record(intent || h == nil && !p.buffered, edits(e))
	}
	if h != nil {
		err = e.file.Truncate(size)
	} else {
		err = os.Truncate(p.blob(e.Ino), size)
		if err == nil {
			p.mu.Unlock()
			err = pairSync(p.blob(e.Ino))
			p.mu.Lock()
		}
	}
	if err == nil {
		e.size = size
	}
	return err
}
