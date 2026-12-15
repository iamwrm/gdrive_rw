package main

import (
	"context"
	"errors"
	"math"
	"os"
	"path/filepath"
	"sort"
	"syscall"
	"time"
	"unicode/utf8"

	"github.com/hanwen/go-fuse/v2/fs"
	"github.com/hanwen/go-fuse/v2/fuse"
	"golang.org/x/sys/unix"
)

type pairNode struct {
	fs.Inode
	p *pairStore
	e *pairEntry
}

func (n *pairNode) Fsync(ctx context.Context, h fs.FileHandle, flags uint32) syscall.Errno {
	if f, ok := h.(*pairHandle); ok {
		return f.Fsync(ctx, flags)
	}
	defer n.p.begin().end()
	return errno(n.p.barrier(true))
}

func (n *pairNode) Statfs(ctx context.Context, out *fuse.StatfsOut) syscall.Errno {
	var st syscall.Statfs_t
	if err := syscall.Statfs(n.p.state, &st); err != nil {
		return errno(err)
	}
	out.FromStatfsT(&st)
	return 0
}

func (p *pairStore) attr(e *pairEntry, a *fuse.Attr) {
	a.Ino, a.Mode, a.Size = e.Ino, e.Mode, uint64(e.size)
	a.Uid, a.Gid = uint32(os.Getuid()), uint32(os.Getgid())
	if p.Nodes[e.Ino] == e {
		a.Nlink = 1
	}
	a.Blocks = (a.Size + 511) / 512
	a.SetTimes(&e.Modified, &e.Modified, &e.Modified)
}

func (n *pairNode) Getattr(ctx context.Context, h fs.FileHandle, out *fuse.AttrOut) syscall.Errno {
	n.p.mu.Lock()
	defer n.p.mu.Unlock()
	n.p.attr(n.e, &out.Attr)
	return 0
}

func (n *pairNode) child(ctx context.Context, e *pairEntry, out *fuse.EntryOut) *fs.Inode {
	n.p.attr(e, &out.Attr)
	return n.NewInode(ctx, &pairNode{p: n.p, e: e}, fs.StableAttr{Ino: e.Ino, Mode: e.Mode & syscall.S_IFMT})
}

func (n *pairNode) Lookup(ctx context.Context, name string, out *fuse.EntryOut) (*fs.Inode, syscall.Errno) {
	p := n.p
	defer p.lockRead(n.e, false)()
	if err := p.list(ctx, n.e); err != nil {
		return nil, errno(err)
	}
	s := n.e.Children[name]
	if s != nil && s.Blocked {
		return nil, syscall.ENOTSUP
	}
	if s == nil || s.Ino == 0 {
		return nil, syscall.ENOENT
	}
	return n.child(ctx, p.Nodes[s.Ino], out), 0
}

// Start the snapshot on first read, not open. An fd opened before a
// rename must not seed Linux's directory cache with the old names.
type pairDir struct {
	n       *pairNode
	entries []fuse.DirEntry
	off     uint64
}

func (n *pairNode) OpendirHandle(context.Context, uint32) (fs.FileHandle, uint32, syscall.Errno) {
	return &pairDir{n: n}, fuse.FOPEN_CACHE_DIR, 0
}

func (d *pairDir) Seekdir(ctx context.Context, off uint64) syscall.Errno {
	d.off = off
	return 0
}

func (d *pairDir) Readdirent(ctx context.Context) (*fuse.DirEntry, syscall.Errno) {
	if d.off == 0 || d.entries == nil {
		n := d.n
		p := n.p
		unlock := p.lockRead(n.e, false)
		if err := p.list(ctx, n.e); err != nil {
			unlock()
			return nil, errno(err)
		}
		d.entries = make([]fuse.DirEntry, 0, len(n.e.Children))
		for name, s := range n.e.Children {
			if e := p.Nodes[s.Ino]; e != nil {
				d.entries = append(d.entries, fuse.DirEntry{Name: name, Mode: e.Mode, Ino: e.Ino})
			}
		}
		unlock()
		sort.Slice(d.entries, func(i, j int) bool { return d.entries[i].Name < d.entries[j].Name })
	}
	if d.off >= uint64(len(d.entries)) {
		return nil, 0
	}
	entry := d.entries[d.off]
	d.off++
	return &entry, 0
}

func (p *pairStore) changed(e *pairEntry) {
	e.generation++
	e.Modified = time.Now()
	e.Dirty = !e.Private && p.Nodes[e.Ino] == e
	e.Due = e.Modified.Add(p.delay)
	e.Attempts, e.LastError = 0, ""
}

// Cold opens share a verified whole-file download. Truncating opens skip it.
// No file becomes authoritative before its contents and directory are durable.
func (p *pairStore) ensure(ctx context.Context, e *pairEntry, trunc bool) error {
	if err := p.ready(ctx, e); err != nil {
		return err
	}
	if e.dir() {
		return syscall.EISDIR
	}
	e.access = time.Now()
	if e.Cached {
		return nil
	}
	path := p.blob(e.Ino)
	// An interrupted fill/eviction may leave an unindexed clean file.
	if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
		return err
	}
	if trunc {
		e.Inline, e.Cached, e.size = []byte{}, true, 0
		p.changed(e)
		return p.commit(edits(e))
	}
	remote, modified := p.slot(e).Base, e.Modified
	source := p.relative(p.Nodes[e.Parent], e.Name)
	// Reserve space while unlocked so concurrent fills cannot overbook it.
	inline := p.fitsInline(e, remote.Size)
	if inline {
		p.inline += int(remote.Size)
	}
	data, err := pairFill(p, e, func() ([]byte, error) {
		if err := p.api.download(ctx, remote, path); err != nil {
			return nil, err
		}
		// The download already verified size and digest. For small files
		// only the WAL needs a barrier, not the staging file.
		if inline {
			return os.ReadFile(path)
		}
		if err := os.Chtimes(path, time.Now(), modified); err != nil {
			return nil, err
		}
		return nil, errors.Join(pairSync(path), pairSync(filepath.Dir(path)))
	})
	p.event("PULL", "DOWNLOAD", source, "", remote.Size, err)
	if inline || err != nil {
		os.Remove(path)
	}
	if err != nil {
		if inline {
			p.inline -= int(remote.Size)
		}
		return err
	}
	e.Inline, e.Cached, e.size = data, true, remote.Size
	return p.commit(edits(e))
}

func (n *pairNode) Open(ctx context.Context, flags uint32) (fs.FileHandle, uint32, syscall.Errno) {
	p, e := n.p, n.e
	trunc := flags&syscall.O_TRUNC != 0
	defer p.lockRead(e, trunc)()
	err := p.ensure(ctx, e, trunc)
	if err == nil && trunc && e.size != 0 {
		err = p.truncate(e, nil, 0)
	}
	if err != nil {
		return nil, 0, errno(err)
	}
	h, err := p.handle(e, flags)
	openFlags := uint32(fuse.FOPEN_KEEP_CACHE)
	if err == nil && !h.write {
		openFlags |= fuse.FOPEN_NOFLUSH
	}
	return h, openFlags, errno(err)
}

func (n *pairNode) makeEntry(ctx context.Context, name string, mode uint32) (*pairEntry, error) {
	p, d := n.p, n.e
	if !utf8.ValidString(name) {
		return nil, syscall.EILSEQ
	}
	if err := p.list(ctx, d); err != nil {
		return nil, err
	}
	if s := d.Children[name]; s != nil {
		if s.Ino != 0 || s.Blocked {
			return nil, syscall.EEXIST
		}
		if s.Base.dir() || s.Sent == "mkdir" || mode&syscall.S_IFDIR != 0 {
			return nil, syscall.ENOTSUP
		}
	}
	e := p.insert(d, name, mode)
	if e.dir() {
		e.Listed = true
	} else {
		e.Inline, e.Cached = []byte{}, true
	}
	p.changed(e)
	d.Modified = e.Modified
	delta := edits(d, e)
	delta.link(d, name)
	return e, p.record(false, delta)
}

func (n *pairNode) Create(ctx context.Context, name string, flags, mode uint32, out *fuse.EntryOut) (*fs.Inode, fs.FileHandle, uint32, syscall.Errno) {
	defer n.p.begin().end()
	e, err := n.makeEntry(ctx, name, syscall.S_IFREG|mode&0777)
	if err != nil {
		return nil, nil, 0, errno(err)
	}
	h, err := n.p.handle(e, flags)
	if err != nil {
		return nil, nil, 0, errno(err)
	}
	if err := n.p.barrier(false); err != nil {
		e.opened--
		return nil, nil, 0, errno(err)
	}
	return n.child(ctx, e, out), h, fuse.FOPEN_KEEP_CACHE, 0
}

func (n *pairNode) Mkdir(ctx context.Context, name string, mode uint32, out *fuse.EntryOut) (*fs.Inode, syscall.Errno) {
	defer n.p.begin().end()
	e, err := n.makeEntry(ctx, name, syscall.S_IFDIR|mode&0777)
	if err != nil {
		return nil, errno(err)
	}
	if err := n.p.barrier(false); err != nil {
		return nil, errno(err)
	}
	return n.child(ctx, e, out), 0
}

func (n *pairNode) Setattr(ctx context.Context, fh fs.FileHandle, in *fuse.SetAttrIn, out *fuse.AttrOut) syscall.Errno {
	p, e := n.p, n.e
	defer p.begin().end()
	if p.failure != nil {
		return errno(p.failure)
	}
	uid, setUID := in.GetUID()
	gid, setGID := in.GetGID()
	if (setUID && uid != uint32(os.Getuid())) || (setGID && gid != uint32(os.Getgid())) {
		return syscall.EPERM
	}
	h, _ := fh.(*pairHandle)
	if size, ok := in.GetSize(); ok {
		if size > math.MaxInt64 {
			return syscall.EFBIG
		}
		if h == nil {
			if err := p.ensure(ctx, e, size == 0); err != nil {
				return errno(err)
			}
		}
		if err := p.truncate(e, h, int64(size)); err != nil {
			return errno(err)
		}
	}
	mode, chmod := in.GetMode()
	mt, touch := in.GetMTime()
	if touch {
		if e.blob() && p.Nodes[e.Ino] == e {
			if err := os.Chtimes(p.blob(e.Ino), time.Now(), mt); err != nil {
				return errno(err)
			}
		}
		e.Modified = mt
	}
	if chmod {
		e.Mode = e.Mode&syscall.S_IFMT | mode&0777
	}
	p.attr(e, &out.Attr)
	if (chmod || touch) && p.Nodes[e.Ino] == e {
		return errno(p.commit(edits(e)))
	}
	return 0
}

func (p *pairStore) detach(d, e *pairEntry) {
	s := d.Children[e.Name]
	s.Ino = 0
	if p.RootID != "" || (s.Base.ID == "" && s.Reserved == "") {
		delete(d.Children, e.Name)
	}
	delete(p.Nodes, e.Ino)
	d.Modified = time.Now()
}

func (p *pairStore) dispose(delta pairDelta, e *pairEntry) error {
	if e != nil {
		delta.Remove = e.Ino
		if e.opened == 0 {
			p.inline -= len(e.Inline)
		}
	}
	if err := p.record(false, delta); err != nil {
		return err
	}
	blob := e != nil && e.blob()
	err := p.barrier(blob)
	// A durable unlink must precede removal of an external backing file.
	if blob && err == nil {
		os.Remove(p.blob(e.Ino))
	}
	return err
}

func (n *pairNode) remove(ctx context.Context, name string, dir bool) syscall.Errno {
	p, d := n.p, n.e
	defer p.begin().end()
	if err := p.list(ctx, d); err != nil {
		return errno(err)
	}
	s := d.Children[name]
	if s == nil || s.Ino == 0 {
		return syscall.ENOENT
	}
	e := p.Nodes[s.Ino]
	if dir {
		if err := p.list(ctx, e); err != nil {
			return errno(err)
		}
		if d.Children[name] != s || s.Ino != e.Ino {
			return syscall.EAGAIN
		}
		for _, child := range e.Children {
			if child.Ino != 0 || child.Blocked {
				return syscall.ENOTEMPTY
			}
		}
	} else if e.dir() {
		return syscall.EISDIR
	}
	if p.RootID != "" {
		if s.Reserved != "" || s.Sent != "" {
			return syscall.EBUSY
		}
		if dir {
			for _, op := range p.Changes {
				if op.Parent == e.Ino {
					return syscall.EBUSY
				}
			}
		}
	}
	p.detach(d, e)
	delta := edits(d)
	if p.RootID != "" && s.Base.ID != "" {
		p.schedule(&delta, s.Base, 0, "")
		delta.Change.Source = p.relative(d, name)
	}
	delta.link(d, name)
	return errno(p.dispose(delta, e))
}

func (n *pairNode) Unlink(ctx context.Context, name string) syscall.Errno {
	return n.remove(ctx, name, false)
}

func (n *pairNode) Rmdir(ctx context.Context, name string) syscall.Errno {
	return n.remove(ctx, name, true)
}

func (n *pairNode) Rename(ctx context.Context, name string, parent fs.InodeEmbedder, dest string, flags uint32) syscall.Errno {
	if flags&^unix.RENAME_NOREPLACE != 0 {
		return syscall.ENOTSUP
	}
	if !utf8.ValidString(dest) {
		return syscall.EILSEQ
	}
	p, from, to := n.p, n.e, parent.(*pairNode).e
	defer p.begin().end()
	for _, dir := range []*pairEntry{from, to} {
		if err := p.list(ctx, dir); err != nil {
			return errno(err)
		}
	}
	s := from.Children[name]
	if s == nil || s.Ino == 0 {
		return syscall.ENOENT
	}
	e := p.Nodes[s.Ino]
	private := to.Private || p.localOnly(dest)
	if from == to && name == dest {
		return 0
	}
	moving := p.RootID != "" && s.Base.ID != ""
	if p.RootID != "" && (s.Reserved != "" || s.Sent != "") {
		return syscall.EBUSY
	}
	if moving && private {
		return syscall.ENOTSUP
	}
	if e.dir() {
		if (!moving && s.Base.ID != "") || s.Reserved != "" || private != e.Private {
			return syscall.ENOTSUP
		}
		for a := to; a != nil; a = p.Nodes[a.Parent] {
			if a == e {
				return syscall.EINVAL
			}
		}
	} else if !moving {
		if err := p.ensure(ctx, e, false); err != nil {
			return errno(err)
		}
	}
	if from.Children[name] != s || s.Ino != e.Ino || p.Nodes[to.Ino] != to {
		return syscall.EAGAIN
	}
	var old *pairEntry
	if dst := to.Children[dest]; dst != nil {
		if moving {
			return syscall.EEXIST
		}
		if dst.Blocked || dst.Base.dir() || dst.Sent == "mkdir" || e.dir() {
			return syscall.ENOTSUP
		}
		old = p.Nodes[dst.Ino]
		if old != nil {
			if flags&unix.RENAME_NOREPLACE != 0 {
				return syscall.EEXIST
			}
			if old.dir() {
				return syscall.EISDIR
			}
			p.detach(to, old)
			// An editor's temporary inode replaces bytes, not the destination's
			// Drive identity (including any unacknowledged upload).
			to.setSlot(dest, dst)
		}
	}
	p.detach(from, e)
	if moving {
		to.setSlot(dest, s)
	}
	p.attach(to, dest, e)
	if moving {
		// No download or content upload for a metadata-only move.
		e.generation++
	} else {
		modified := e.Modified
		p.changed(e)
		e.Modified = modified
	}
	to.Modified = time.Now()
	delta := edits(e, from)
	if moving {
		p.schedule(&delta, s.Base, to.Ino, dest)
		delta.Change.Source = p.relative(from, name)
		delta.Change.Target = p.relative(to, dest)
	}
	if from != to {
		delta.node(to)
	}
	delta.link(from, name)
	delta.link(to, dest)
	return errno(p.dispose(delta, old))
}
