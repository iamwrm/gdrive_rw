package main

import (
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/hanwen/go-fuse/v2/fuse"
)

func TestDirectoryMetadata(t *testing.T) {
	v, s := setup(t, MiB)
	r := rootNode(v)
	var wg sync.WaitGroup
	for range 12 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			d, e := r.Readdir(ctx)
			if e != 0 {
				t.Error(e)
				return
			}
			d.Close()
		}()
	}
	wg.Wait()
	for _, name := range []string{"huge", "small"} {
		if _, e := r.Lookup(ctx, name, &fuse.EntryOut{}); e != 0 {
			t.Fatal(e)
		}
	}
	if _, e := r.Lookup(ctx, "missing", &fuse.EntryOut{}); e != syscall.ENOENT {
		t.Fatal(e)
	}
	if n := s.requests.Load(); n != 2 {
		t.Fatalf("expected only two page requests, got %d", n)
	}
	if _, e := r.Mkdir(ctx, "dir", 0700, &fuse.EntryOut{}); e != 0 {
		t.Fatal(e)
	}
	if _, ok := v.dirs.Load("root"); ok {
		t.Fatal("stale listing after mkdir")
	}
	v.ttl = time.Millisecond
	if _, err := v.list(ctx, "root", ""); err != nil {
		t.Fatal(err)
	}
	time.Sleep(5 * time.Millisecond)
	s.stale.Store(true)
	m, err := v.list(ctx, "root", "")
	if err != nil || m["huge"].Version != "2" {
		t.Fatal("expired listing not refreshed", err)
	}
}
