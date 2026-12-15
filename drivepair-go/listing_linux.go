package main

import (
	"context"
	"time"
)

// A completed listing is immutable. Invalidation detaches even in-flight
// listings so a concurrent load cannot republish pre-write metadata.
type listing struct {
	ready   chan struct{}
	items   map[string]item
	expires time.Time
	err     error
}

func (v *volume) list(ctx context.Context, parent, name string) (map[string]item, error) {
	if v.ttl == 0 {
		return v.api.list(ctx, parent, name)
	}
	for {
		value, ok := v.dirs.Load(parent)
		if !ok {
			// A direct path lookup should not enumerate a large directory.
			if name != "" {
				return v.api.list(ctx, parent, name)
			}
			l := &listing{ready: make(chan struct{})}
			if _, loaded := v.dirs.LoadOrStore(parent, l); loaded {
				continue
			}
			l.items, l.err = v.api.list(ctx, parent, "")
			if l.err != nil {
				v.dirs.CompareAndDelete(parent, l)
			} else {
				l.expires = time.Now().Add(v.ttl)
				time.AfterFunc(v.ttl, func() { v.dirs.CompareAndDelete(parent, l) })
			}
			close(l.ready)
			return l.items, l.err
		}
		l := value.(*listing)
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-l.ready:
		}
		if l.err == nil && time.Now().Before(l.expires) {
			return l.items, nil
		}
		v.dirs.CompareAndDelete(parent, l)
	}
}
