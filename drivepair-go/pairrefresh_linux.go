package main

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"syscall"

	"github.com/hanwen/go-fuse/v2/fs"
	"golang.org/x/sys/unix"
)

// Directory ioctl, no pointer argument. Unlike setxattr it does not hold
// the root inode locked across a kernel entry invalidation.
const refreshCmd = 0xDA01

func refreshFD(fd int) error {
	count, _, err := unix.Syscall(unix.SYS_IOCTL, uintptr(fd), refreshCmd, 0)
	if err == syscall.ESTALE {
		return fmt.Errorf("partial refresh: missing, moved, replaced or ambiguous remote files left unchanged: %w", err)
	}
	if err == syscall.ENOTTY {
		return fmt.Errorf("refresh requires an updated My Drive mount root: %w", err)
	}
	if err != 0 {
		return fmt.Errorf("refresh incomplete; close open files, check pending changes and retry: %w", err)
	}
	fmt.Printf("Refreshed %d known file(s) from Drive.\n", count)
	return nil
}

type refreshTarget struct {
	file *pairEntry
	name string
	base item
	path string
}

func (n *pairNode) Ioctl(ctx context.Context, _ fs.FileHandle, cmd uint32, _ uint64, _, _ []byte) (int32, syscall.Errno) {
	p := n.p
	if cmd != refreshCmd || p.RootID == "" || n.e.Ino != 1 {
		return 0, syscall.ENOTTY
	}
	groups := map[string][]refreshTarget{}
	p.mu.Lock()
	if len(p.Changes) != 0 || p.failure != nil {
		p.mu.Unlock()
		return 0, syscall.EBUSY
	}
	for _, e := range p.Nodes {
		if e.dir() || e.Private {
			continue
		}
		s := p.slot(e)
		if e.Dirty || s.Sent != "" || s.Reserved != "" {
			p.mu.Unlock()
			return 0, syscall.EBUSY
		}
		id := p.folderID(p.Nodes[e.Parent])
		groups[id] = append(groups[id], refreshTarget{e, e.Name, s.Base, p.relative(p.Nodes[e.Parent], e.Name)})
	}
	p.mu.Unlock()
	var count int32
	var skipped syscall.Errno
	for id, targets := range groups {
		files, err := p.api.list(ctx, id, "")
		if err != nil {
			p.event("PULL", "LIST", filepath.Dir(targets[0].path), "", -1, err)
			return 0, errno(err)
		}
		for _, t := range targets {
			f := files[t.name]
			if !f.at(id, t.name) || f.ID != t.base.ID || f.dir() || f.MD5Checksum == "" {
				p.event("PULL", "REFRESH", t.path, "", -1, syscall.ESTALE)
				skipped = syscall.ESTALE
				continue
			}
			if f.Version == t.base.Version && f.MD5Checksum == t.base.MD5Checksum && f.Size == t.base.Size {
				continue
			}
			if err := n.replaceClean(ctx, id, t, f); err != nil {
				p.event("PULL", "REFRESH", t.path, "", -1, err)
				if err == syscall.EBUSY {
					skipped = syscall.EBUSY
					continue
				}
				return 0, errno(err)
			}
			count++
		}
	}
	return count, skipped
}

func (n *pairNode) cachedDir(d *pairEntry) *fs.Inode {
	if d.Ino == 1 {
		return &n.Inode
	}
	if parent := n.cachedDir(n.p.Nodes[d.Parent]); parent != nil {
		return parent.GetChild(d.Name)
	}
	return nil
}

func (n *pairNode) replaceClean(ctx context.Context, id string, t refreshTarget, f item) error {
	p, e := n.p, t.file
	p.begin()
	defer p.end()
	safe := func() bool {
		if p.failure != nil || len(p.Changes) != 0 || p.Nodes[e.Ino] != e || e.Name != t.name || e.Dirty || e.Private || e.opened != 0 || e.loading != nil {
			return false
		}
		s := p.slot(e)
		return s.Base.ID == t.base.ID && s.Base.Version == t.base.Version && s.Base.MD5Checksum == t.base.MD5Checksum && s.Sent == "" && s.Reserved == "" && p.folderID(p.Nodes[e.Parent]) == id
	}
	if !safe() {
		return syscall.EBUSY
	}
	// Stage cached replacements separately. A failed download must leave
	// the old offline copy and its journal reference intact.
	cached := e.Cached || p.pinned(e)
	if cached {
		dir := filepath.Dir(p.blob(e.Ino))
		tmp, err := os.MkdirTemp(dir, ".refresh-")
		if err != nil {
			return err
		}
		defer os.RemoveAll(tmp)
		path := filepath.Join(tmp, "new")
		p.end()
		err = p.api.download(ctx, f, path)
		if err == nil {
			err = os.Chtimes(path, f.ModifiedTime, f.ModifiedTime)
		}
		if err == nil {
			err = pairSync(path)
		}
		p.begin()
		if err != nil {
			return err
		}
		if !safe() {
			return syscall.EBUSY
		}
		if err = os.Rename(path, p.blob(p.Next)); err != nil {
			return err
		}
		if err = pairSync(dir); err != nil {
			p.Next++ // Never reuse the number of an orphan after a failed barrier.
			return err
		}
	}
	d := p.Nodes[e.Parent]
	parent := n.cachedDir(d)
	delete(p.Nodes, e.Ino)
	d.Children[t.name].Base = f
	next := p.insert(d, t.name, e.Mode)
	next.size, next.Modified, next.Cached = f.Size, f.ModifiedTime, cached
	delta := edits(next)
	delta.link(d, t.name)
	if err := p.dispose(delta, e); err != nil {
		return err
	}
	if cached {
		p.event("PULL", "REFRESH", t.path, "", f.Size, nil)
	} else {
		p.event("PULL", "METADATA", t.path, "", -1, nil)
	}
	if parent != nil {
		p.end()
		code := parent.NotifyEntry(t.name)
		p.begin()
		if code != 0 && code != syscall.ENOENT {
			return code
		}
	}
	return nil
}
