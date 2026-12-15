package main

import (
	"context"
	"crypto/md5"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"sync/atomic"
	"syscall"
	"testing"

	"github.com/hanwen/go-fuse/v2/fs"
	"github.com/hanwen/go-fuse/v2/fuse"
	"time"
)

func pairFixture(t *testing.T, delay time.Duration) (*pairStore, *atomic.Int32) {
	t.Helper()
	var calls atomic.Int32
	data := []byte("original")
	file := item{ID: "f1", Name: "doc", Parents: []string{"test-folder"}, Version: "1", Size: int64(len(data)),
		MD5Checksum: fmt.Sprintf("%x", md5.Sum(data)), ModifiedTime: time.Now()}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		switch r.URL.Path {
		case files + "/test-folder":
			json.NewEncoder(w).Encode(item{ID: "test-folder", Name: "isolated", MimeType: folder, Parents: []string{"root"}})
		case files:
			json.NewEncoder(w).Encode(map[string]any{"files": []item{file}})
		case files + "/f1":
			if r.URL.Query().Get("alt") == "media" {
				w.Write(data)
			} else {
				json.NewEncoder(w).Encode(file)
			}
		default:
			w.WriteHeader(503)
		}
	}))
	t.Cleanup(srv.Close)
	api := &drive{srv.Client(), srv.URL, make(chan struct{}, 8)}
	p, err := openPair(t.Context(), api, t.TempDir(), "test-folder", 0, delay)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(p.close)
	return p, &calls
}

func TestPairColdWarmRestart(t *testing.T) {
	p, calls := pairFixture(t, time.Second)
	ctx := t.Context()
	if _, err := openPair(ctx, p.api, p.state, p.Folder, 0, time.Second); err == nil {
		t.Fatal("second writer acquired lock")
	}
	p.begin()
	root := p.Nodes[1]
	if err := p.list(ctx, root); err != nil {
		t.Fatal(err)
	}
	if err := p.list(ctx, root); err != nil || calls.Load() != 2 {
		t.Fatal(err, calls.Load())
	}
	e := p.Nodes[root.Children["doc"].Ino]
	p.end()
	var handles [4]*pairHandle
	done := make(chan error, len(handles))
	for i := range handles {
		go func() {
			p.begin()
			defer p.end()
			err := p.ensure(ctx, e, false)
			if err == nil {
				handles[i], err = p.handle(e, syscall.O_RDWR)
			}
			done <- err
		}()
	}
	for range handles {
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	}
	if calls.Load() != 3 {
		t.Fatal("cold opens did not coalesce", calls.Load())
	}
	if _, err := handles[0].Write(ctx, []byte("edit"), 0); err != 0 {
		t.Fatal(err)
	}
	if err := handles[0].Fsync(ctx, 0); err != 0 {
		t.Fatal(err)
	}
	if got := pairRead(t, handles[1], 8); string(got) != "editinal" {
		t.Fatal(string(got))
	}
	for _, h := range handles {
		h.Release(ctx)
	}
	p.trim()
	p.close()
	q, err := openPair(ctx, p.api, p.state, p.Folder, 0, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer q.close()
	b := q.Nodes[e.Ino].Inline
	if q.inline != len(b) || !q.Nodes[e.Ino].Dirty || string(b) != "editinal" || calls.Load() != 3 {
		t.Fatal("lost dirty data or contacted Drive on restart")
	}
}

func TestPairFailedFillReleasesCapacity(t *testing.T) {
	p, calls := pairFixture(t, time.Second)
	defer p.begin().end()
	ctx := t.Context()
	root := p.Nodes[1]
	if err := p.list(ctx, root); err != nil {
		t.Fatal(err)
	}
	slot := root.Children["doc"]
	e := p.Nodes[slot.Ino]
	sum := slot.Base.MD5Checksum
	slot.Base.MD5Checksum = "not-the-content"
	if err := p.ensure(ctx, e, false); err == nil || p.inline != 0 || e.Cached || e.loading != nil {
		t.Fatal("failed download retained bytes or reservation", err)
	}
	slot.Base.MD5Checksum = sum
	if err := p.ensure(ctx, e, false); err != nil || string(e.Inline) != "original" || p.inline != 8 || calls.Load() != 4 {
		t.Fatal("retry", err)
	}
	if _, err := os.Stat(p.blob(e.Ino)); !os.IsNotExist(err) {
		t.Fatal("staging file retained", err)
	}
}

func TestPairCleanEvictionAndTruncate(t *testing.T) {
	ctx := t.Context()
	p, calls := pairFixture(t, time.Second)
	p.begin()
	root := p.Nodes[1]
	if err := p.list(ctx, root); err != nil {
		t.Fatal(err)
	}
	e := p.Nodes[root.Children["doc"].Ino]
	if err := p.ensure(ctx, e, false); err != nil {
		t.Fatal(err)
	}
	h, err := p.handle(e, syscall.O_RDONLY)
	if err != nil {
		t.Fatal(err)
	}
	p.trim()
	if !e.Cached {
		t.Fatal("evicted open blob")
	}
	p.end()
	h.Release(ctx)
	p.begin()
	defer p.end()
	p.trim()
	if _, err := os.Stat(p.blob(e.Ino)); e.Cached || !os.IsNotExist(err) {
		t.Fatal("closed clean blob not evicted", err)
	}
	if err := p.ensure(ctx, e, true); err != nil {
		t.Fatal(err)
	}
	p.trim()
	if !e.Cached || !e.Dirty || e.size != 0 || calls.Load() != 3 {
		t.Fatal("cold truncate fetched the original or lost the dirty empty blob")
	}
}

func TestPairReplaceAndRetry(t *testing.T) {
	ctx := t.Context()
	p, _ := pairFixture(t, 0)
	n := &pairNode{p: p, e: p.Nodes[1]}
	p.begin()
	tmp, err := n.makeEntry(ctx, ".doc.swp", syscall.S_IFREG|0600)
	if err != nil || !tmp.Private || tmp.Dirty {
		t.Fatal(err, tmp)
	}
	h, err := p.handle(tmp, syscall.O_RDWR)
	if err != nil {
		t.Fatal(err)
	}
	p.end()
	defer h.Release(ctx)
	if _, code := h.Write(ctx, []byte("new"), 0); code != 0 {
		t.Fatal(code)
	}
	if code := n.Rename(ctx, tmp.Name, n, "doc", 0); code != 0 {
		t.Fatal(code)
	}
	if tmp.Private || !tmp.Dirty || p.slot(tmp).Base.ID != "f1" {
		t.Fatal("lost target baseline")
	}
	if !p.publishOne(ctx) || tmp.Attempts != 1 || !tmp.Dirty || p.publishOne(ctx) {
		t.Fatal("expected durable backoff after 503")
	}
	if code := n.Unlink(ctx, "doc"); code != 0 {
		t.Fatal(code)
	}
	if _, code := h.Write(ctx, []byte("x"), 0); code != 0 {
		t.Fatal(code)
	}
	res, code := h.Read(ctx, make([]byte, 8), 0)
	if code != 0 {
		t.Fatal(code)
	}
	b, _ := res.Bytes(nil)
	if string(b) != "xew" || p.publishOne(ctx) {
		t.Fatal("unlinked handle changed namespace", string(b))
	}
}

// Test-only transport injection. Production has no arbitrary API host or
// no-auth switch; this subprocess cannot use real credentials.
func TestPairKernelServer(t *testing.T) {
	endpoint := os.Getenv("DRIVEPAIR_PAIR_MOCK")
	if endpoint == "" {
		t.Skip("use bench/fs.py")
	}
	u, err := url.Parse(endpoint)
	if err != nil || u.Hostname() != "127.0.0.1" || u.Scheme != "http" || u.Port() == "" {
		t.Fatal("invalid mock endpoint")
	}
	base := os.Getenv("HOME")
	if !filepath.IsAbs(base) {
		t.Fatal("missing isolated home")
	}
	api := &drive{&http.Client{Timeout: 20 * time.Second}, endpoint, make(chan struct{}, 8)}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	mnt := filepath.Join(base, "mnt")
	ready := func() {
		if err := os.WriteFile(filepath.Join(base, "mount-ready"), nil, 0600); err != nil {
			t.Fatal(err)
		}
	}
	id, state := "test-folder", filepath.Join(base, ".drivepair", "fs-v1", "test-folder")
	budget, delay := int64(32*MiB), 750*time.Millisecond
	switch os.Getenv("DRIVEPAIR_PAIR_VARIANT") {
	case "legacy":
		root, err := api.meta(ctx, "root")
		if err != nil {
			t.Fatal(err)
		}
		cache, err := newCache(filepath.Join(base, "blocks"), 512*MiB)
		if err != nil {
			t.Fatal(err)
		}
		ttl := 15 * time.Second
		v := &volume{api: api, cache: cache, home: base, maxWrite: 256 * MiB, ttl: ttl}
		n := &node{v: v, f: root, expires: time.Now().Add(ttl)}
		srv, err := fs.Mount(mnt, n, &fs.Options{EntryTimeout: &ttl, AttrTimeout: &ttl, MountOptions: fuse.MountOptions{Name: "drivepair", Options: []string{"nosuid", "nodev", "noexec"}}})
		if err != nil {
			t.Fatal(err)
		}
		ready()
		srv.Wait()
		return
	case "auto", "tiny", "serial":
		id = autoID([]byte("{}"))
		state = filepath.Join(base, ".drivepair", "fs-auto-v1")
		delay = 2 * time.Second
		if os.Getenv("DRIVEPAIR_PAIR_VARIANT") == "tiny" {
			budget = 0
		}
	case "":
	default:
		t.Fatal("unknown variant")
	}
	p, err := openPair(ctx, api, state, id, budget, delay)
	if err != nil {
		t.Fatal(err)
	}
	defer p.close()
	if os.Getenv("DRIVEPAIR_PAIR_VARIANT") == "serial" {
		p.trashWidth = 1
	}
	p.buffered = os.Getenv("DRIVEPAIR_PAIR_BUFFERED") == "1"
	srv, err := pairMount(mnt, p)
	if err != nil {
		t.Fatal(err)
	}
	// A visible mount can still be inside go-fuse's startup poll.
	ready()
	done := make(chan struct{})
	go func() { defer close(done); p.worker(ctx) }()
	srv.Wait()
	cancel()
	<-done
	if p.failure != nil {
		t.Fatal(p.failure)
	}
}
