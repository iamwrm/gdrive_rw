package main

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/url"
	"syscall"
	"time"
	"unicode/utf8"

	"github.com/hanwen/go-fuse/v2/fs"
	"golang.org/x/sys/unix"
)

// edits prevents a new writer from opening between preflight and PATCH.
// Don't let an existing writer's later Flush undo a rename or trash.
func (n *node) writeParent(ctx context.Context, name string) (item, error) {
	if n.v.maxWrite == 0 {
		return item{}, syscall.EROFS
	}
	if !utf8.ValidString(name) {
		return item{}, syscall.EILSEQ
	}
	if !(item{Name: name}).visible() {
		return item{}, syscall.EINVAL
	}
	n.v.mu.Lock()
	busy := n.v.writer != nil
	n.v.mu.Unlock()
	if busy {
		return item{}, syscall.EBUSY
	}
	// Recheck the binding of the immediate parent, even within the TTL.
	return n.metadata(ctx, true)
}

func (n *node) checkNew(ctx context.Context, name string) (item, error) {
	p, err := n.writeParent(ctx, name)
	if err != nil {
		return item{}, err
	}
	return p, n.v.api.checkVacant(ctx, p.ID, name)
}

// An empty name asks whether a directory has any children.
func (d *drive) checkVacant(ctx context.Context, parent, name string) error {
	matches, err := d.list(ctx, parent, name)
	if err != nil || len(matches) == 0 {
		return err
	}
	if name == "" {
		return syscall.ENOTEMPTY
	}
	return syscall.EEXIST
}

func (n *node) Unlink(ctx context.Context, name string) syscall.Errno {
	return n.change(ctx, name, nil, "", false)
}

func (n *node) Rmdir(ctx context.Context, name string) syscall.Errno {
	return n.change(ctx, name, nil, "", true)
}

func (n *node) Rename(ctx context.Context, name string, parent fs.InodeEmbedder, dest string, flags uint32) syscall.Errno {
	if n.v.maxWrite == 0 {
		return syscall.EROFS
	}
	if flags&^unix.RENAME_NOREPLACE != 0 {
		return syscall.ENOTSUP
	}
	to, ok := parent.(*node)
	if !ok || to.v != n.v {
		return syscall.EXDEV
	}
	if dest == "" {
		return syscall.EINVAL
	}
	return n.change(ctx, name, to, dest, false)
}

// Lists can be stale. Recheck the exact ID at commit and use a conditional
// update when the server supplies an ETag. Drive has no destination lock.
func (d *drive) readForPatch(ctx context.Context, id string) (item, map[string]string, error) {
	headers := map[string]string{"Content-Type": "application/json"}
	var current item
	err := d.request(ctx, "GET", files+"/"+url.PathEscape(id)+"?fields="+fields, nil, nil, func(r *http.Response) error {
		if tag := r.Header.Get("ETag"); tag != "" {
			headers["If-Match"] = tag
		}
		return decode(&current)(r)
	})
	return current, headers, err
}

// Both writers issue the same metadata PATCH after their own preflight.
// A missing destination is Trash, never a permanent delete.
func (d *drive) patchEntry(ctx context.Context, f item, parent, name string, headers map[string]string) (item, error) {
	q := url.Values{"fields": {fields}}
	var update map[string]any
	switch {
	case parent == "" && name == "":
		update = map[string]any{"trashed": true}
	case parent == "" || name == "":
		return item{}, syscall.EINVAL
	default:
		update = map[string]any{"name": name}
		if parent != f.Parents[0] {
			q.Set("removeParents", f.Parents[0])
			q.Set("addParents", parent)
		}
	}
	data, _ := json.Marshal(update)
	var result item
	err := d.request(ctx, "PATCH", files+"/"+url.PathEscape(f.ID)+"?"+q.Encode(), bytes.NewReader(data), headers, decode(&result))
	return result, err
}

func (f item) at(parent, name string) bool {
	return f.ID != "" && !f.Trashed && f.visible() && f.Name == name && len(f.Parents) == 1 && f.Parents[0] == parent
}

// A nil destination means Trash, never permanent deletion. Drive allows
// duplicate names and has no atomic replace, so refuse occupied targets.
func (n *node) change(ctx context.Context, name string, to *node, dest string, rmdir bool) syscall.Errno {
	v := n.v
	v.edits.Lock()
	defer v.edits.Unlock()
	from, err := n.writeParent(ctx, name)
	if err != nil {
		return errno(err)
	}
	defer v.dirs.Delete(from.ID)
	matches, err := v.api.list(ctx, from.ID, name)
	if err != nil {
		return errno(err)
	}
	f, found := matches[name]
	if !found {
		return syscall.ENOENT
	}
	if f.ID == "" {
		return syscall.ENOTUNIQ
	}
	if !f.visible() {
		return syscall.ENOTSUP
	}
	if !f.at(from.ID, name) {
		return syscall.ESTALE
	}

	// A remote replacement must not inherit the user's rm/mv request.
	var child *node
	if in := n.GetChild(name); in != nil {
		child = in.Operations().(*node)
		child.mu.Lock()
		old := child.f
		child.mu.Unlock()
		if old.ID != f.ID || old.Name != name || old.dir() != f.dir() || old.Version != f.Version {
			return syscall.ESTALE
		}
		if f.dir() && to != nil {
			for a := &to.Inode; a != nil; _, a = a.Parent() {
				if a == in {
					return syscall.EINVAL
				}
			}
		}
	}

	var parent string
	if to == nil {
		if f.dir() && !rmdir {
			return syscall.EISDIR
		}
		if !f.dir() && rmdir {
			return syscall.ENOTDIR
		}
		if rmdir {
			if err := v.api.checkVacant(ctx, f.ID, ""); err != nil {
				return errno(err)
			}
		}
	} else {
		if to == n && name == dest {
			return 0
		}
		target, err := to.checkNew(ctx, dest)
		if err != nil {
			return errno(err)
		}
		parent = target.ID
		if parent == f.ID {
			return syscall.EINVAL
		}
		if parent != from.ID {
			defer v.dirs.Delete(parent)
		}
	}

	current, headers, err := v.api.readForPatch(ctx, f.ID)
	if err != nil {
		return errno(err)
	}
	if current.ID != f.ID || !current.at(from.ID, f.Name) || current.dir() != f.dir() || current.Version != f.Version {
		return syscall.ESTALE
	}
	result, err := v.api.patchEntry(ctx, f, parent, dest, headers)
	if err != nil {
		return errno(err)
	}
	if result.ID != f.ID || result.Trashed != (to == nil) || (to != nil && (!result.at(parent, dest) || result.dir() != f.dir())) {
		return syscall.EIO
	}
	// go-fuse moves the inode itself on success. Keep our Drive binding
	// consistent, including later opens and metadata refreshes.
	if child != nil {
		child.mu.Lock()
		child.f, child.parent, child.expires = result, parent, time.Now().Add(v.ttl)
		child.mu.Unlock()
	}
	return 0
}
