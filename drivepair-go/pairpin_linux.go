package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"syscall"

	"golang.org/x/sys/unix"
)

const pinWidth = 16
const pinAttr = "user.drivepair.pin"

// Use the open directory's mount ID, not a path prefix or a marker file.
// Never create an xattr on an unrelated filesystem after an unmount.
func runPin(cmd string, args []string) error {
	if cmd == "refresh" && len(args) == 0 {
		home, err := os.UserHomeDir()
		if err != nil {
			return err
		}
		args = []string{home + "/DriveRW"}
	}
	if len(args) != 1 {
		return fmt.Errorf("usage: drivepair %s DIRECTORY", cmd)
	}
	fd, err := unix.Open(args[0], unix.O_RDONLY|unix.O_CLOEXEC|unix.O_DIRECTORY|unix.O_NOFOLLOW, 0)
	if err != nil {
		return err
	}
	defer unix.Close(fd)
	var st unix.Statx_t
	if err = unix.Statx(fd, "", unix.AT_EMPTY_PATH, unix.STATX_MNT_ID, &st); err != nil {
		return err
	}
	mounts, err := os.ReadFile("/proc/self/mountinfo")
	if err != nil {
		return err
	}
	prefix := fmt.Sprintf("%d ", st.Mnt_id)
	for _, m := range strings.Split(string(mounts), "\n") {
		if strings.HasPrefix(m, prefix) && strings.Contains(m, " - fuse.drivepair-auto DrivePair-local ") {
			if cmd == "refresh" {
				return refreshFD(fd)
			}
			if err = unix.Fsetxattr(fd, pinAttr, []byte(cmd), 0); err != nil {
				return fmt.Errorf("%s failed; check status and retry: %w", cmd, err)
			}
			return nil
		}
	}
	return errors.New("expected a directory on a drivepair fs --my-drive mount")
}

func (p *pairStore) pinned(e *pairEntry) bool {
	for d := e; d != nil; d = p.Nodes[d.Parent] {
		if d.Pinned {
			return true
		}
	}
	return false
}

// Keep Linux's negative caching for unsupported attribute reads (ls -l).
func (n *pairNode) Getxattr(context.Context, string, []byte) (uint32, syscall.Errno) {
	return 0, syscall.ENOSYS
}

func (n *pairNode) Setxattr(ctx context.Context, attr string, data []byte, flags uint32) syscall.Errno {
	p, e := n.p, n.e
	if p.RootID == "" || attr != pinAttr {
		return syscall.ENOTSUP
	}
	pin := string(data) == "pin"
	if flags != 0 || (!pin && string(data) != "unpin") {
		return syscall.EINVAL
	}
	if pin && e.Ino == 1 {
		return syscall.EPERM
	}
	defer p.begin().end()
	if !e.dir() {
		return syscall.ENOTDIR
	}
	if err := p.ready(ctx, e); err != nil {
		return errno(err)
	}
	// Persist protection before the first fetch. A failed run is resumable:
	// the partial cache stays pinned but the caller never sees success.
	e.Pinned = pin
	if err := p.commit(edits(e)); err != nil || !pin {
		return errno(err)
	}
	return errno(p.prefetch(ctx, e))
}

// The intent survives a failed pin. Derive completeness from the
// journaled cache, not a success bit that can go stale after a move.
func (idx *pairIndex) complete(e *pairEntry) bool {
	if !e.dir() || !e.Listed {
		return e.Cached
	}
	for _, s := range e.Children {
		if s.Blocked || s.Ino == 0 || !idx.complete(idx.Nodes[s.Ino]) {
			return false
		}
	}
	return true
}

// Each batch shares the mount's HTTP slots and the cold-open protocol.
// Mutate the queue under the store locks, never hold them while joining.
func (p *pairStore) prefetch(ctx context.Context, root *pairEntry) error {
	queue := []*pairEntry{root}
	var blocked bool
	for len(queue) != 0 {
		n := min(pinWidth, len(queue))
		batch := queue[:n]
		queue = queue[n:]
		var failure error
		p.end()
		pairParallel(n, func(i int) {
			defer p.begin().end()
			e := batch[i]
			if failure != nil || !root.Pinned {
				return
			}
			if e.dir() {
				if err := p.list(ctx, e); err != nil {
					failure = err
					return
				}
				for _, s := range e.Children {
					blocked = blocked || s.Blocked
					if child := p.Nodes[s.Ino]; child != nil && !child.Cached {
						queue = append(queue, child)
					}
				}
			} else if err := p.ensure(ctx, e, false); err != nil {
				failure = err
			}
		})
		p.begin()
		if failure != nil || ctx.Err() != nil {
			return errors.Join(failure, ctx.Err())
		}
		if !root.Pinned || p.Nodes[root.Ino] != root {
			return syscall.EAGAIN
		}
	}
	if blocked {
		return syscall.ENOTSUP
	}
	if !p.complete(root) {
		return syscall.EAGAIN
	}
	return nil
}
