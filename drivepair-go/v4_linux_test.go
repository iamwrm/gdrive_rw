package main

import (
	"bytes"
	"crypto/md5"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"syscall"
	"testing"
)

func BenchmarkV4Range(b *testing.B) {
	v, s := setup(b, MiB)
	c := catalog{api: v.api, dir: b.TempDir()}
	if err := c.stream(ctx, sample, 0, 4096, io.Discard); err != nil {
		b.Fatal(err)
	}
	data := make([]byte, 4096)
	for _, n := range []int{1, 512, 16384} {
		b.Run(fmt.Sprint(n), func(b *testing.B) {
			for i := 1; i < n; i++ {
				name := filepath.Join(c.dir, "blocks", fmt.Sprintf("%064x.blk", i))
				if err := os.WriteFile(name, data, 0600); err != nil {
					b.Fatal(err)
				}
			}
			b.ReportAllocs()
			for b.Loop() {
				if err := c.stream(ctx, sample, 0, 4096, io.Discard); err != nil {
					b.Fatal(err)
				}
			}
			if s.ranges.Load() != 1 {
				b.Fatal("unexpected download")
			}
		})
	}
}

func TestV4SparseRead(t *testing.T) {
	v, s := setup(t, MiB)
	c := catalog{api: v.api, dir: t.TempDir()}
	f, err := c.resolve(ctx, "huge")
	if err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	if err = c.printDir(ctx, item{ID: "root", MimeType: folder}, &out); err != nil {
		t.Fatal(err)
	}
	if s.ranges.Load() != 0 || s.requests.Load() != 2 {
		t.Fatal("metadata read fetched content or missed catalog")
	}
	for range 2 {
		out.Reset()
		if err = c.stream(ctx, f, huge-123, 4096, &out); err != nil {
			t.Fatal(err)
		}
		if out.Len() != 123 || out.Bytes()[122] != 255 {
			t.Fatal(out.Len())
		}
	}
	if s.ranges.Load() != 1 || s.requests.Load() != 4 {
		t.Fatal("expected one Range GET and one metadata check across two cache opens", s.requests.Load())
	}
	out.Reset()
	if err = c.stream(ctx, f, huge-2*MiB+1, MiB, &out); err != nil || out.Len() != MiB || out.Bytes()[0] != 1 || out.Bytes()[MiB-1] != 0 || s.ranges.Load() != 2 {
		t.Fatal("unaligned stream across a cache miss and hit", err)
	}
	c.refresh = true
	if _, err = c.resolve(ctx, "huge"); err != nil || s.requests.Load() != 8 {
		t.Fatal(err)
	}
}

func TestV4NativePin(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	data := []byte("print(42)\n")
	folderItem := item{ID: "project", Name: "project", MimeType: folder, Parents: []string{"root"}}
	code := item{ID: "source", Name: "code.py", MimeType: "text/plain", Parents: []string{"project"}, Size: int64(len(data)), MD5Checksum: fmt.Sprintf("%x", md5.Sum(data)), Version: "1"}
	var downloads atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "GET" {
			t.Error("unexpected write", r.Method)
			http.Error(w, "write", 403)
			return
		}
		switch r.URL.Path {
		case files + "/project":
			json.NewEncoder(w).Encode(folderItem)
		case files:
			json.NewEncoder(w).Encode(map[string]any{"files": []item{code}})
		case files + "/source":
			downloads.Add(1)
			w.Write(data)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()
	api := &drive{srv.Client(), srv.URL, make(chan struct{}, 8)}
	c := catalog{api: api, dir: t.TempDir()}
	path := "root folder/project"
	if err := c.pin(ctx, home, path, folderItem, false); err != nil {
		t.Fatal(err)
	}
	name := pinName(path)
	if len(name) != 35 {
		t.Fatal(name)
	}
	p := project{state: filepath.Join(home, ".drivepair/workspaces", name)}
	if err := p.loadPin(home, name); err != nil {
		t.Fatal(err)
	}
	if p.dir != filepath.Join(home, "Drive", path) {
		t.Fatal(p.dir)
	}
	if err := workspace([]string{"status", name}); err != nil {
		t.Fatal(err)
	}
	local := filepath.Join(p.dir, "code.py")
	got, err := os.ReadFile(local)
	if err != nil || !bytes.Equal(got, data) {
		t.Fatal(err)
	}
	if err = api.download(ctx, code, local); err == nil {
		t.Fatal("overwrote local file")
	}
	if err = c.pin(ctx, home, path+"/sub", folderItem, false); err == nil {
		t.Fatal("accepted overlapping checkout")
	}
	if downloads.Load() != 1 {
		t.Fatal(downloads.Load())
	}
	if err = os.Rename(p.dir, p.dir+"-old"); err != nil {
		t.Fatal(err)
	}
	if err = os.Mkdir(p.dir, 0700); err != nil {
		t.Fatal(err)
	}
	if err = p.loadPin(home, name); err == nil {
		t.Fatal("accepted replacement")
	}
	code.MD5Checksum = "bad"
	if err = api.download(ctx, code, local); err == nil {
		t.Fatal("ignored checksum")
	}
	if _, err = os.Lstat(local); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("published partial file")
	}
}

func TestV4Boundaries(t *testing.T) {
	for _, s := range []string{"../../x", "a/../b", "/./a", "x//y", "."} {
		if _, err := remotePath(s); err == nil {
			t.Fatal(s)
		}
	}
	home := t.TempDir()
	if err := os.Symlink(t.TempDir(), filepath.Join(home, "Drive")); err != nil {
		t.Fatal(err)
	}
	if _, err := nativePath(home, "foo", true); err == nil {
		t.Fatal("followed a symlink")
	}
	if err := reserve(home, 1<<61); !errors.Is(err, syscall.ENOSPC) {
		t.Fatal(err)
	}
}
