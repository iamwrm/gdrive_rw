package main

import (
	"context"
	"crypto/md5"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"github.com/hanwen/go-fuse/v2/fs"
	"github.com/hanwen/go-fuse/v2/fuse"
	"io"
	"mime"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

const huge int64 = 4 << 40

var ctx = context.Background()
var sample = item{ID: "a", Name: "huge", Size: huge, Version: "1", MimeType: "text/plain", Parents: []string{"root"}}

type fake struct {
	ranges, requests atomic.Int64
	stale, bad       atomic.Bool
	mu               sync.Mutex
	written          string
}

func (s *fake) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.requests.Add(1)
	w.Header().Set("Content-Type", "application/json")
	send := func(x any) { json.NewEncoder(w).Encode(x) }
	f := sample
	if s.stale.Load() {
		f.Version = "2"
	}
	small := item{ID: "b", Name: "small", Size: 4, Version: f.Version, Parents: []string{"root"}}
	switch r.URL.Path {
	case files + "/root":
		send(item{ID: "root", MimeType: folder})
	case files:
		q := r.URL.Query()
		if r.Method == "POST" {
			send(item{ID: "dir", Name: "dir", MimeType: folder})
			return
		}
		if strings.Contains(q.Get("q"), "name =") {
			if strings.Contains(q.Get("q"), "'huge'") {
				send(map[string]any{"files": []item{f}})
			} else {
				send(map[string]any{"files": []item{}})
			}
		} else if q.Get("pageToken") == "" {
			send(map[string]any{"files": []item{f}, "nextPageToken": "more"})
		} else {
			send(map[string]any{"files": []item{small}})
		}
	case files + "/a", files + "/b":
		if strings.HasSuffix(r.URL.Path, "/b") {
			f = small
		}
		if r.URL.Query().Get("alt") != "media" {
			send(f)
			return
		}
		s.ranges.Add(1)
		var lo, hi int64
		fmt.Sscanf(r.Header.Get("Range"), "bytes=%d-%d", &lo, &hi)
		if hi < lo || lo < 0 || hi >= f.Size || hi-lo >= MiB {
			http.Error(w, "range", 416)
			return
		}
		if s.bad.Load() {
			w.Write([]byte("bad"))
			return
		}
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", lo, hi, f.Size))
		w.WriteHeader(206)
		if f.ID == "b" {
			io.WriteString(w, "test"[lo:hi+1])
			return
		}
		b := make([]byte, hi-lo+1)
		for i := range b {
			b[i] = byte(int64(i) + lo)
		}
		w.Write(b)
	case "/upload" + files, "/upload" + files + "/b":
		if r.URL.Query().Get("uploadType") == "multipart" {
			typ, params, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
			if err != nil || typ != "multipart/related" {
				http.Error(w, "invalid multipart", 400)
				return
			}
			reader := multipart.NewReader(r.Body, params["boundary"])
			meta, err := reader.NextPart()
			if err != nil {
				http.Error(w, "no metadata", 400)
				return
			}
			var info item
			if json.NewDecoder(meta).Decode(&info) != nil {
				http.Error(w, "invalid metadata", 400)
				return
			}
			part, err := reader.NextPart()
			if err != nil {
				http.Error(w, "no payload", 400)
				return
			}
			data, _ := io.ReadAll(part)
			s.mu.Lock()
			s.written = string(data)
			s.mu.Unlock()
			if r.Method == "PATCH" {
				info = small
			} else {
				info.ID = "new"
			}
			info.Size = int64(len(data))
			info.MD5Checksum = fmt.Sprintf("%x", md5.Sum(data))
			info.Version = "3"
			send(info)
			return
		}
		w.Header().Set("Location", "http://"+r.Host+"/upload")
		send(struct{}{})
	case "/upload":
		b, _ := io.ReadAll(r.Body)
		s.mu.Lock()
		s.written = string(b)
		s.mu.Unlock()
		small.Size = int64(len(b))
		small.MD5Checksum = fmt.Sprintf("%x", md5.Sum(b))
		small.Version = "3"
		send(small)
	default:
		http.NotFound(w, r)
	}
}
func setup(t testing.TB, cap int64) (*volume, *fake) {
	t.Helper()
	s := new(fake)
	srv := httptest.NewServer(s)
	t.Cleanup(srv.Close)
	home := t.TempDir()
	c, e := newCache(filepath.Join(home, "blocks"), cap)
	if e != nil {
		t.Fatal(e)
	}
	return &volume{api: &drive{srv.Client(), srv.URL, make(chan struct{}, 8)}, cache: c, home: home, ttl: time.Minute, maxWrite: 2 * MiB}, s
}
func rootNode(v *volume) *node {
	r := &node{v: v, f: item{ID: "root", MimeType: folder}, expires: time.Now().Add(time.Minute)}
	fs.NewNodeFS(r, &fs.Options{})
	return r
}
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

func TestLazy(t *testing.T) {
	v, s := setup(t, 4*MiB)
	r := rootNode(v)
	dir, e := r.Readdir(ctx)
	if e != 0 {
		t.Fatal(e)
	}
	count := 0
	for dir.HasNext() {
		dir.Next()
		count++
	}
	dir.Close()
	if count != 2 {
		t.Fatal("pagination")
	}
	in, e := r.Lookup(ctx, "huge", &fuse.EntryOut{})
	if e != 0 {
		t.Fatal(e)
	}
	n := in.Operations().(*node)
	h, _, e := n.Open(ctx, 0)
	if e != 0 || s.ranges.Load() != 0 {
		t.Fatal("eager download", e)
	}
	b := make([]byte, 4096)
	res, e := h.(*handle).Read(ctx, b, huge-123)
	if e != 0 || res.Size() != 123 || b[122] != 255 || s.ranges.Load() != 1 {
		t.Fatal("tail", e)
	}
	res, e = h.(*handle).Read(ctx, b, huge)
	if e != 0 || res.Size() != 0 {
		t.Fatal("EOF")
	}
	res, e = h.(*handle).Read(ctx, b, MiB-1)
	if e != 0 || res.Size() != 4096 || b[0] != 255 || b[1] != 0 || s.ranges.Load() != 3 {
		t.Fatal("cross-block")
	}
}
func TestParallel(t *testing.T) {
	v, s := setup(t, 2*MiB)
	var wg sync.WaitGroup
	for i := range 64 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			b := make([]byte, 128)
			_, e := v.cache.read(ctx, v.api, sample, int64(i), b)
			if e != nil || b[0] != byte(i) {
				t.Error(i, e)
			}
		}()
	}
	wg.Wait()
	if s.ranges.Load() != 1 {
		t.Fatal("duplicate requests")
	}
}
func TestEvictAndRestart(t *testing.T) {
	v, s := setup(t, 2*MiB)
	b := make([]byte, 1)
	for _, i := range []int64{0, 1, 0, 2, 1} {
		if _, e := v.cache.read(ctx, v.api, sample, i*MiB, b); e != nil {
			t.Fatal(e)
		}
	}
	if s.ranges.Load() != 4 || v.cache.used != 2*MiB {
		t.Fatal("eviction")
	}
	c, e := newCache(v.cache.dir, 2*MiB)
	if e != nil {
		t.Fatal(e)
	}
	if _, e = c.read(ctx, v.api, sample, MiB, b); e != nil || s.ranges.Load() != 4 {
		t.Fatal("persistent hit")
	}
	next := sample
	next.Version = "2"
	s.stale.Store(true)
	if _, e := v.cache.read(ctx, v.api, next, MiB, b); e != nil || s.ranges.Load() != 5 {
		t.Fatal("hot block reused across versions", e)
	}
	c, e = newCache(v.cache.dir, 0)
	if e != nil || c.used != 0 {
		t.Fatal("zero budget")
	}
}
func TestRejectBadAndStale(t *testing.T) {
	v, s := setup(t, MiB)
	s.bad.Store(true)
	if _, e := v.cache.read(ctx, v.api, sample, 0, make([]byte, 4)); e == nil {
		t.Fatal("ignored range")
	}
	s.bad.Store(false)
	s.stale.Store(true)
	if _, e := v.cache.read(ctx, v.api, sample, 0, make([]byte, 4)); e != syscall.ESTALE || v.cache.used != 0 {
		t.Fatal(e)
	}
}
func TestEdit(t *testing.T) {
	for _, stale := range []bool{false, true} {
		v, s := setup(t, MiB)
		n := &node{v: v, f: item{ID: "b", Name: "small", Size: 4, Version: "1"}, parent: "root", expires: time.Now().Add(time.Minute)}
		file, _, e := n.Open(ctx, syscall.O_RDWR)
		if e != 0 {
			t.Fatal(e)
		}
		h := file.(*handle)
		if _, e = h.Write(ctx, []byte("X"), 1); e != 0 {
			t.Fatal(e)
		}
		s.stale.Store(stale)
		e = h.Flush(ctx)
		h.Release(ctx)
		s.mu.Lock()
		got := s.written
		s.mu.Unlock()
		if stale {
			b, _ := os.ReadFile(h.edit.Name())
			if e != syscall.ESTALE || string(b) != "tXst" || got != "" {
				t.Fatal("conflict", e)
			}
		} else if e != 0 || got != "tXst" {
			t.Fatal("upload", e, got)
		}
	}
}
func TestCreate(t *testing.T) {
	v, _ := setup(t, MiB)
	r := rootNode(v)
	_, file, _, e := r.Create(ctx, "empty", 0, 0600, &fuse.EntryOut{})
	if e != 0 {
		t.Fatal(e)
	}
	h := file.(*handle)
	if e = h.Fsync(ctx, 0); e != 0 {
		t.Fatal(e)
	}
	h.Release(ctx)
	if _, e = r.Mkdir(ctx, "dir", 0700, &fuse.EntryOut{}); e != 0 {
		t.Fatal(e)
	}
	v.maxWrite = 0
	if _, _, _, e = r.Create(ctx, "denied", 0, 0600, &fuse.EntryOut{}); e != syscall.EROFS {
		t.Fatal(e)
	}
}
func TestLogin(t *testing.T) {
	var challenge atomic.Value
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h := sha256.Sum256([]byte(r.FormValue("code_verifier")))
		if base64.RawURLEncoding.EncodeToString(h[:]) != challenge.Load() || r.FormValue("code") != "demo" {
			t.Error("PKCE")
		}
		w.Header().Set("Content-Type", "application/json")
		io.WriteString(w, "{\"access_token\":\"a\",\"refresh_token\":\"mock\"}")
	}))
	defer srv.Close()
	c := credentials{ID: "client"}.config()
	c.Endpoint.TokenURL = srv.URL
	timeout, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	tok, e := authorize(timeout, c, func(link string) {
		u, _ := url.Parse(link)
		q := u.Query()
		challenge.Store(q.Get("code_challenge"))
		for _, state := range []string{"bad", q.Get("state")} {
			res, e := http.Get(q.Get("redirect_uri") + "?code=demo&state=" + state)
			if e != nil {
				t.Fatal(e)
			}
			if (state == "bad") != (res.StatusCode == 400) {
				t.Fatal("state")
			}
			res.Body.Close()
		}
	})
	if e != nil || tok != "mock" {
		t.Fatal(e)
	}
}
func BenchmarkBlockReads(b *testing.B) {
	v, s := setup(b, 4*MiB)
	buf := make([]byte, 4096)
	for _, n := range []int{1, 4} {
		b.Run(fmt.Sprintf("warm-%d", n), func(b *testing.B) {
			for i := range n {
				if _, err := v.cache.read(ctx, v.api, sample, int64(i*MiB), buf); err != nil {
					b.Fatal(err)
				}
			}
			before := s.ranges.Load()
			b.ReportAllocs()
			for i := 0; b.Loop(); i++ {
				off := int64(i%n*MiB + i%256*len(buf))
				if _, err := v.cache.read(ctx, v.api, sample, off, buf); err != nil || buf[255] != 255 {
					b.Fatal(err)
				}
			}
			if s.ranges.Load() != before {
				b.Fatal("warm read missed cache")
			}
		})
	}
	b.Run("cold", func(b *testing.B) {
		b.ReportAllocs()
		for i := 4; b.Loop(); i++ {
			if _, err := v.cache.read(ctx, v.api, sample, int64(i*MiB), buf); err != nil || buf[255] != 255 {
				b.Fatal(err)
			}
		}
	})
}

func TestBench(t *testing.T) {
	v, s := setup(t, 4*MiB)
	b := make([]byte, MiB)
	start := time.Now()
	for i := range 32 {
		if _, e := v.cache.read(ctx, v.api, sample, int64(i*MiB), b); e != nil || b[255] != 255 {
			t.Fatal(e)
		}
	}
	elapsed := time.Since(start)
	start = time.Now()
	for i := range 1000 {
		if _, e := v.cache.read(ctx, v.api, sample, int64(31*MiB+(i%256)*4096), b[:4096]); e != nil {
			t.Fatal(e)
		}
	}
	hot := time.Since(start)
	if s.ranges.Load() != 32 || v.cache.used != 4*MiB {
		t.Fatal("cache")
	}
	t.Logf("32 MiB cold %.1f MiB/s, 1000 warm 4 KiB reads %.2f ms, disk cache %d MiB", 32/elapsed.Seconds(), hot.Seconds()*1000, v.cache.used/MiB)
}

func TestDeniedOperations(t *testing.T) {
	v, s := setup(t, MiB)
	root := rootNode(v)
	v.maxWrite = 0
	if root.Unlink(ctx, "a") != syscall.EROFS || root.Rmdir(ctx, "dir") != syscall.EROFS || root.Rename(ctx, "a", root, "b", 0) != syscall.EROFS || s.requests.Load() != 0 {
		t.Fatal("read-only mount attempted a mutation")
	}
	v.maxWrite = 2 * MiB
	n := &node{v: v, f: sample, expires: time.Now().Add(time.Minute)}
	file, _, e := n.Open(ctx, syscall.O_RDWR)
	if e != 0 {
		t.Fatal(e)
	}
	h := file.(*handle)
	defer h.Release(ctx)
	if _, e = h.Write(ctx, []byte("x"), 0); e != syscall.EFBIG || s.ranges.Load() != 0 {
		t.Fatal("staging limit")
	}
}

func TestKernelMount(t *testing.T) {
	if os.Getenv("DRIVEPAIR_FUSE_TEST") != "1" {
		t.Skip("set DRIVEPAIR_FUSE_TEST=1 on a FUSE host")
	}
	v, s := setup(t, 4*MiB)
	root := &node{v: v, f: item{ID: "root", MimeType: folder}, expires: time.Now().Add(time.Minute)}
	dir, err := os.MkdirTemp("", "dp-fuse-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.Remove(dir)
	server, err := fs.Mount(dir, root, &fs.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if e := server.Unmount(); e != nil {
			t.Error(e)
		}
	}()
	f, err := os.Open(filepath.Join(dir, "huge"))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if s.ranges.Load() != 0 {
		t.Fatal("premature download")
	}
	b := make([]byte, 123)
	if _, err = f.ReadAt(b, huge-123); err != nil || b[122] != 255 {
		t.Fatal("seek", err)
	}
	out, err := os.Create(filepath.Join(dir, "new"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err = out.WriteString("ok"); err == nil {
		err = out.Sync()
	}
	closeErr := out.Close()
	if err != nil || closeErr != nil {
		t.Fatal(err, closeErr)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.written != "ok" {
		t.Fatal("upload")
	}
}
