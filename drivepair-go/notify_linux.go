package main

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"golang.org/x/sys/unix"
)

const reconcileInterval = 5 * time.Minute

// Only the scheduler owns this fd and its watch descriptor map. The kernel
// buffers saves during uploads. On overflow or a directory move, discard
// the mapping and rebuild it while rescanning the tree.
type notifier struct {
	fd   int
	dirs map[int]string
	buf  [64 << 10]byte
}

func newNotifier() (*notifier, error) {
	fd, err := unix.InotifyInit1(unix.IN_NONBLOCK | unix.IN_CLOEXEC)
	if err != nil {
		return nil, err
	}
	return &notifier{fd: fd, dirs: map[int]string{}}, nil
}

func (w *notifier) close() {
	if w != nil {
		unix.Close(w.fd)
	}
}
func (w *notifier) add(path, rel string) error {
	if w == nil {
		return nil
	}
	const mask = unix.IN_ONLYDIR | unix.IN_DONT_FOLLOW | unix.IN_CREATE | unix.IN_DELETE | unix.IN_CLOSE_WRITE | unix.IN_MODIFY | unix.IN_ATTRIB | unix.IN_MOVED_FROM | unix.IN_MOVED_TO | unix.IN_MOVE_SELF | unix.IN_DELETE_SELF
	id, err := unix.InotifyAddWatch(w.fd, path, mask)
	if err == nil {
		w.dirs[id] = rel
	}
	return err
}

func (w *notifier) read(paths map[string]struct{}) (rebuild bool, err error) {
	for {
		n, err := unix.Read(w.fd, w.buf[:])
		if err == unix.EAGAIN {
			return false, nil
		}
		if err == unix.EINTR {
			continue
		}
		if err != nil {
			return true, err
		}
		if n == 0 {
			return true, nil
		}
		for b := w.buf[:n]; len(b) >= unix.SizeofInotifyEvent; {
			wd := int(binary.NativeEndian.Uint32(b))
			mask := binary.NativeEndian.Uint32(b[4:])
			length := int(binary.NativeEndian.Uint32(b[12:]))
			b = b[unix.SizeofInotifyEvent:]
			parent, ok := w.dirs[wd]
			if !ok || length == 0 || length > len(b) || mask&(unix.IN_Q_OVERFLOW|unix.IN_IGNORED|unix.IN_UNMOUNT) != 0 {
				return true, nil
			}
			name := string(bytes.TrimRight(b[:length], "\x00"))
			b = b[length:]
			if ignored(name) {
				continue
			}
			if mask&unix.IN_ISDIR != 0 {
				return true, nil
			}
			paths[filepath.Join(parent, name)] = struct{}{}
		}
	}
}

func (p *project) watch(ctx context.Context) error {
	q, err := p.loadQueue()
	if err != nil {
		return err
	}
	var w *notifier
	defer func() { w.close() }()
	var next time.Time
	for ctx.Err() == nil {
		if !time.Now().Before(next) {
			w.close()
			w, err = newNotifier()
			if err == nil {
				err = q.reconcile(w)
			}
			if err != nil {
				if errors.Is(err, errCheckpoint) {
					return err
				}
				w.close()
				w = nil
				fmt.Fprintln(os.Stderr, "inotify unavailable; fallback to 2s scans:", err)
				if err = q.reconcile(nil); err != nil {
					return err
				}
				next = time.Now().Add(2 * time.Second)
			} else {
				fmt.Printf("reconciled: %d directory watches, %d pending\n", len(w.dirs), len(q.jobs))
				next = time.Now().Add(reconcileInterval)
			}
		}
		if w != nil {
			paths := map[string]struct{}{}
			rebuild, err := w.read(paths)
			if err != nil {
				return err
			}
			if rebuild {
				next = time.Time{}
				continue
			}
			if err = q.refresh(paths); err != nil {
				return err
			}
		}
		if err = q.run(ctx, false); err != nil {
			if ctx.Err() != nil {
				return nil
			}
			if errors.Is(err, errCheckpoint) {
				return err
			}
			fmt.Fprintln(os.Stderr, "push:", err)
		}
		// Coalesce bursts before persisting; idle trees perform no file I/O.
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(200 * time.Millisecond):
		}
	}
	return nil
}
