package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"syscall"
	"time"

	"golang.org/x/sys/unix"
)

const trashGrace = 30 * time.Second

// An inode alone can be reused after unlink. Require a filesystem that also
// exposes creation time, and pin the checkout root before acting on absences.
func objectKey(path string) (string, error) {
	var s unix.Statx_t
	if err := unix.Statx(unix.AT_FDCWD, path, unix.AT_SYMLINK_NOFOLLOW, unix.STATX_INO|unix.STATX_BTIME|unix.STATX_TYPE, &s); err != nil {
		return "", err
	}
	if s.Mask&unix.STATX_BTIME == 0 || s.Mode&unix.S_IFMT == unix.S_IFLNK {
		return "", fmt.Errorf("cannot establish identity for %q", path)
	}
	return fmt.Sprintf("%d:%d:%d:%d:%d", s.Dev_major, s.Dev_minor, s.Ino, s.Btime.Sec, s.Btime.Nsec), nil
}
func (p *project) mirror() bool { return p.index["."].Key != "" }

func (p *project) absent(path string) error {
	k, err := objectKey(p.dir)
	if err != nil || k != p.index["."].Key {
		return errors.New("workspace root missing or replaced; refusing remote changes")
	}
	if path == "." || !filepath.IsLocal(path) {
		return syscall.EINVAL
	}
	_, err = os.Lstat(filepath.Join(p.dir, path))
	if !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("%q is not confirmed absent", path)
	}
	return nil
}

// Reconcile names before uploading contents. Directory moves rekey all
// descendants, so restart planning after each successful server mutation.
func (q *uploadQueue) applyChanges(ctx context.Context, force bool) error {
	p := q.p
	for {
		var missing []string
		for path, job := range q.jobs {
			if job.Remove {
				missing = append(missing, path)
			}
		}
		if len(missing) == 0 {
			return nil
		}
		sort.Strings(missing)
		targets := map[string]string{}
		for path, j := range q.jobs {
			if j.Remove || p.index[path].Remote.ID != "" {
				continue
			}
			k, err := objectKey(filepath.Join(p.dir, path))
			if err != nil {
				return err
			}
			if _, ok := targets[k]; ok {
				targets[k] = ""
			} else {
				targets[k] = path
			}
		}
		moved := false
		for _, src := range missing {
			dst := targets[p.index[src].Key]
			if dst == "" {
				continue
			}
			if !force && time.Now().Before(q.jobs[dst].Due) {
				continue
			}
			if err := p.changeRemote(ctx, src, dst); err != nil {
				return fmt.Errorf("move %q to %q: %w", src, dst, err)
			}
			moved = true
			break
		}
		if !moved {
			// A copy across filesystems must be acknowledged before its old version
			// can go to trash. Never trash a batch if any upload is still pending.
			if len(missing) != len(q.jobs) {
				return nil
			}
			if len(missing) > 20 {
				return fmt.Errorf("refusing bulk trash of %d paths; review the worktree", len(missing))
			}
			src := missing[len(missing)-1] // descendants first
			if time.Now().Before(q.jobs[src].Due) {
				if force {
					return fmt.Errorf("trash still within %s safety window; retry push later", trashGrace)
				}
				return nil
			}
			if err := p.changeRemote(ctx, src, ""); err != nil {
				return fmt.Errorf("trash %q: %w", src, err)
			}
		}
		if err := p.save(); err != nil {
			return fmt.Errorf("%w: %w", errCheckpoint, err)
		}
		if err := q.reconcile(nil); err != nil {
			return err
		}
	}
}

// dst == "" means Drive trash, never permanent deletion.
func (p *project) changeRemote(ctx context.Context, src, dst string) error {
	if err := p.absent(src); err != nil {
		return err
	}
	rec := p.index[src]
	old := rec.Remote
	parent := p.index[filepath.Dir(src)].Remote.ID
	if old.ID == "" || parent == "" || old.Name != filepath.Base(src) {
		return syscall.ESTALE
	}
	current, err := p.api.meta(ctx, old.ID)
	if dst == "" && current.Trashed && current.ID == old.ID {
		delete(p.index, src)
		return nil
	}
	if err != nil {
		return err
	}
	if current.ID != old.ID || len(current.Parents) != 1 || current.dir() != old.dir() {
		return syscall.ESTALE
	}
	if !old.dir() && (old.MD5Checksum == "" || old.MD5Checksum != current.MD5Checksum) {
		return syscall.ESTALE
	}
	params := url.Values{"fields": {fields}}
	update := map[string]any{}
	alreadyMoved := false
	if dst == "" {
		if old.dir() {
			children, err := p.api.list(ctx, old.ID, "")
			if err != nil {
				return err
			}
			if len(children) != 0 {
				return syscall.ENOTEMPTY
			}
		}
		update["trashed"] = true
	} else {
		key, err := objectKey(filepath.Join(p.dir, dst))
		if err != nil || key != rec.Key {
			return syscall.ESTALE
		}
		newParent, err := p.folder(ctx, filepath.Dir(dst))
		if err != nil {
			return err
		}
		name := filepath.Base(dst)
		alreadyMoved = current.Name == name && current.Parents[0] == newParent
		matches, err := p.api.list(ctx, newParent, name)
		if err != nil {
			return err
		}
		if f, ok := matches[name]; ok && f.ID != old.ID {
			return syscall.EEXIST
		}
		update["name"] = name
		if newParent != parent {
			params.Set("removeParents", parent)
			params.Set("addParents", newParent)
		}
	}
	if !alreadyMoved {
		if current.Name != old.Name || current.Parents[0] != parent {
			return syscall.ESTALE
		}
		if err := p.absent(src); err != nil {
			return err
		}
		data, _ := json.Marshal(update)
		var result item
		if err = p.api.request(ctx, "PATCH", files+"/"+url.PathEscape(old.ID)+"?"+params.Encode(), bytes.NewReader(data), map[string]string{"Content-Type": "application/json"}, decode(&result)); err != nil {
			return err
		}
		if result.ID != old.ID || result.Trashed != (dst == "") {
			return syscall.EIO
		}
		current = result
	}
	delete(p.index, src)
	if dst != "" {
		rec.Remote = current
		p.index[dst] = rec
		if old.dir() {
			for path, child := range p.index {
				if strings.HasPrefix(path, src+"/") {
					delete(p.index, path)
					p.index[dst+path[len(src):]] = child
				}
			}
		}
	}
	return nil
}
