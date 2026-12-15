package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/hanwen/go-fuse/v2/fs"
	"github.com/hanwen/go-fuse/v2/fuse"
	"golang.org/x/sys/unix"
)

// Exercise Drive ID and parent semantics; no live transport or credentials.
type changeMock struct {
	mu      sync.Mutex
	objects map[string]item
	patches int
	fail    int
	badAck  bool
}

func (s *changeMock) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	defer s.mu.Unlock()
	q := r.URL.Query()
	send := func(v any) { json.NewEncoder(w).Encode(v) }
	switch {
	case r.Method == "GET" && r.URL.Path == files:
		var list []item
		for _, f := range s.objects {
			if f.Trashed || len(f.Parents) != 1 {
				continue
			}
			filter := quote(f.Parents[0]) + " in parents and trashed = false"
			if q.Get("q") == filter || q.Get("q") == filter+" and name = "+quote(f.Name) {
				list = append(list, f)
			}
		}
		send(map[string]any{"files": list})
		return
	case r.Method == "POST" && r.URL.Path == files:
		var f item
		if json.NewDecoder(r.Body).Decode(&f) != nil || !f.dir() {
			w.WriteHeader(400)
			return
		}
		f.ID = fmt.Sprint(len(s.objects))
		f.Version = "1"
		s.objects[f.ID] = f
		send(f)
		return
	}
	f, ok := s.objects[strings.TrimPrefix(r.URL.Path, files+"/")]
	if !ok {
		w.WriteHeader(404)
		return
	}
	if r.Method == "GET" {
		w.Header().Set("ETag", strconv.Quote(f.Version))
		send(f)
		return
	}
	if r.Method != "PATCH" {
		w.WriteHeader(405)
		return
	}
	if r.Header.Get("If-Match") != strconv.Quote(f.Version) {
		w.WriteHeader(412)
		return
	}
	s.patches++
	if s.fail != 0 {
		w.WriteHeader(s.fail)
		return
	}
	var delta struct {
		Name    string
		Trashed bool
	}
	if json.NewDecoder(r.Body).Decode(&delta) != nil || delta.Trashed == (delta.Name != "") {
		w.WriteHeader(400)
		return
	}
	if dst := q.Get("addParents"); dst != "" {
		if q.Get("removeParents") != f.Parents[0] || !s.objects[dst].dir() {
			w.WriteHeader(400)
			return
		}
		f.Parents = []string{dst}
	}
	if delta.Trashed {
		f.Trashed = true
	} else {
		f.Name = delta.Name
	}
	f.Version = fmt.Sprint(s.patches + 1)
	s.objects[f.ID] = f
	if s.badAck {
		f.ID = "wrong"
	}
	send(f)
}

func mutationVolume(t *testing.T) (*volume, *changeMock) {
	t.Helper()
	s := &changeMock{objects: map[string]item{
		"root":  {ID: "root", MimeType: folder},
		"file":  {ID: "file", Name: "test_md.swp", Version: "1", Parents: []string{"root"}},
		"dir":   {ID: "dir", Name: "dir", MimeType: folder, Version: "1", Parents: []string{"root"}},
		"other": {ID: "other", Name: "doc", Version: "1", Parents: []string{"root"}},
	}}
	srv := httptest.NewServer(s)
	t.Cleanup(srv.Close)
	return &volume{api: &drive{srv.Client(), srv.URL, make(chan struct{}, 8)}, home: t.TempDir(), maxWrite: MiB, ttl: time.Minute}, s
}

func TestMutationGuards(t *testing.T) {
	v, s := mutationVolume(t)
	root := rootNode(v)
	check := func(got, want syscall.Errno) {
		t.Helper()
		if got != want {
			t.Fatalf("got %v want %v", got, want)
		}
	}
	check(root.Unlink(ctx, "dir"), syscall.EISDIR)
	check(root.Rmdir(ctx, "doc"), syscall.ENOTDIR)
	check(root.Unlink(ctx, "missing"), syscall.ENOENT)
	check(root.Rename(ctx, "doc", root, "test_md.swp", 0), syscall.EEXIST)
	check(root.Rename(ctx, "doc", root, "other", unix.RENAME_EXCHANGE), syscall.ENOTSUP)
	check(root.Rename(ctx, "doc", root, "bad\xff", 0), syscall.EILSEQ)
	s.mu.Lock()
	s.objects["dupe"] = item{ID: "dupe", Name: "doc", Parents: []string{"root"}}
	s.objects["hidden"] = item{ID: "hidden", Name: "sheet", MimeType: "application/vnd.google-apps.spreadsheet", Parents: []string{"dir"}}
	s.mu.Unlock()
	check(root.Unlink(ctx, "doc"), syscall.ENOTUNIQ)
	check(root.Rmdir(ctx, "dir"), syscall.ENOTEMPTY)
	in, code := root.Lookup(ctx, "test_md.swp", &fuse.EntryOut{})
	check(code, 0)
	root.AddChild("test_md.swp", in, false)
	file := in.Operations().(*node)
	h, _, code := file.Open(ctx, syscall.O_RDWR)
	check(code, 0)
	check(root.Unlink(ctx, "test_md.swp"), syscall.EBUSY)
	check(root.Rename(ctx, "test_md.swp", root, "new", 0), syscall.EBUSY)
	h.(*handle).Release(ctx)
	s.mu.Lock()
	f := s.objects["file"]
	delete(s.objects, "file")
	f.ID = "replacement"
	s.objects[f.ID] = f
	s.mu.Unlock()
	check(root.Unlink(ctx, f.Name), syscall.ESTALE)
	check(root.Rename(ctx, f.Name, root, "moved", 0), syscall.ESTALE)
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.patches != 0 {
		t.Fatal("unexpected mutation", s.patches)
	}
}

func TestMutationFailures(t *testing.T) {
	v, s := mutationVolume(t)
	root := rootNode(v)
	for _, tt := range []struct {
		status int
		want   syscall.Errno
	}{{403, syscall.EACCES}, {412, syscall.ESTALE}, {503, syscall.EAGAIN}, {0, syscall.EIO}} {
		s.mu.Lock()
		s.fail, s.badAck = tt.status, tt.status == 0
		s.mu.Unlock()
		if _, err := v.list(ctx, "root", ""); err != nil {
			t.Fatal(err)
		}
		if got := root.Unlink(ctx, "test_md.swp"); got != tt.want {
			t.Fatal(got, tt.want)
		}
		if _, ok := v.dirs.Load("root"); ok {
			t.Fatal("stale listing after uncertain reply")
		}
	}
}

func TestKernelMutations(t *testing.T) {
	if os.Getenv("DRIVEPAIR_FUSE_TEST") != "1" {
		t.Skip("requires Linux kernel FUSE")
	}
	v, s := mutationVolume(t)
	r := &node{v: v, f: item{ID: "root", MimeType: folder}, expires: time.Now().Add(time.Minute)}
	dir := t.TempDir()
	server, err := fs.Mount(dir, r, &fs.Options{EntryTimeout: &v.ttl, AttrTimeout: &v.ttl})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := server.Unmount(); err != nil {
			t.Error(err)
		}
	}()
	path := func(name string) string { return filepath.Join(dir, name) }
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	listing := func(name string) []os.DirEntry {
		t.Helper()
		entries, err := os.ReadDir(path(name))
		must(err)
		return entries
	}
	must(os.Mkdir(path("dest"), 0700))
	listing("")
	listing("dest")
	if out, err := exec.Command("mv", "--", path("test_md.swp"), path("it's new")).CombinedOutput(); err != nil {
		t.Fatalf("mv: %v: %s", err, out)
	}
	if err := os.Rename(path("it's new"), path("doc")); !errors.Is(err, syscall.EEXIST) {
		t.Fatalf("clobber: %v", err)
	}
	must(unix.Renameat2(unix.AT_FDCWD, path("it's new"), unix.AT_FDCWD, path("dest/moved"), unix.RENAME_NOREPLACE))
	if names := listing("dest"); len(names) != 1 || names[0].Name() != "moved" {
		t.Fatal("stale destination")
	}
	if _, err := os.Stat(path("it's new")); !os.IsNotExist(err) {
		t.Fatal("old path retained", err)
	}
	if err := os.Remove(path("dest")); !errors.Is(err, syscall.ENOTEMPTY) {
		t.Fatal("nonempty directory", err)
	}
	must(os.Rename(path("dest"), path("dir/nested")))
	if out, err := exec.Command("rm", "--", path("dir/nested/moved")).CombinedOutput(); err != nil {
		t.Fatalf("rm: %v: %s", err, out)
	}
	if names := listing("dir/nested"); len(names) != 0 {
		t.Fatal("stale listing after unlink")
	}
	must(os.Remove(path("dir/nested")))
	must(os.Remove(path("dir")))
	if names := listing(""); len(names) != 1 || names[0].Name() != "doc" {
		t.Fatal("stale root", names)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.patches != 6 || !s.objects["file"].Trashed || !s.objects["dir"].Trashed || s.objects["other"].Trashed || s.objects["file"].Name != "moved" {
		t.Fatal("wrong remote result", s.patches, s.objects)
	}
}
