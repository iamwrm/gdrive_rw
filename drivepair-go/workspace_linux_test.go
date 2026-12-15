package main

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"syscall"
	"testing"
)

func testProject(t *testing.T) (*project, *fake) {
	t.Helper()
	v, s := setup(t, MiB)
	p := &project{api: v.api, dir: t.TempDir(), state: t.TempDir(), index: map[string]record{
		".":     {Remote: item{ID: "root", MimeType: folder}},
		"small": {Remote: item{ID: "b", Name: "small", Size: 4, Version: "1", Parents: []string{"root"}}},
	}}
	return p, s
}

func put(t *testing.T, path, data string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(data), 0600); err != nil {
		t.Fatal(err)
	}
}

func TestWorkspaceBatch(t *testing.T) {
	p, s := testProject(t)
	path := filepath.Join(p.dir, "small")
	put(t, filepath.Join(p.dir, ".small.swp"), "swap")
	if err := os.Symlink("/etc/passwd", filepath.Join(p.dir, "link")); err != nil {
		t.Fatal(err)
	}
	q, err := p.loadQueue()
	if err != nil {
		t.Fatal(err)
	}
	for _, edit := range []string{"initial", "intermediate", "final"} {
		put(t, path, edit)
		if err := q.reconcile(nil); err != nil {
			t.Fatal(err)
		}
	}
	if s.requests.Load() != 0 {
		t.Fatal("uploaded unstable revision")
	}
	if err := q.reconcile(nil); err != nil {
		t.Fatal(err)
	}
	if err := q.run(ctx, true); err != nil {
		t.Fatal(err)
	}
	s.mu.Lock()
	got := s.written
	s.mu.Unlock()
	if got != "final" || s.requests.Load() != 2 {
		t.Fatalf("unexpected batch: %q, requests %d", got, s.requests.Load())
	}
	data, err := os.ReadFile(filepath.Join(p.state, "index.json"))
	if err != nil {
		t.Fatal(err)
	}
	p.index = nil
	if err = json.Unmarshal(data, &p.index); err != nil {
		t.Fatal(err)
	}
	if err = p.push(ctx); err != nil {
		t.Fatal(err)
	}
	put(t, path, "final")
	if err = p.push(ctx); err != nil {
		t.Fatal(err)
	}
	if err = os.Remove(path); err != nil {
		t.Fatal(err)
	}
	if err = p.push(ctx); err != nil {
		t.Fatal(err)
	}
	if s.requests.Load() != 2 {
		t.Fatal("unchanged content or deletion triggered network requests")
	}
}

func TestWorkspaceConflictRetry(t *testing.T) {
	p, s := testProject(t)
	put(t, filepath.Join(p.dir, "small"), "updated")
	s.stale.Store(true)
	if err := p.push(ctx); !errors.Is(err, syscall.ESTALE) {
		t.Fatal(err)
	}
	if p.index["small"].Local != (stamp{}) {
		t.Fatal("acknowledged rejected edit")
	}
	s.stale.Store(false)
	if err := p.push(ctx); err != nil {
		t.Fatal(err)
	}
	if p.index["small"].Remote.Version != "3" {
		t.Fatal("retry failed")
	}
}

func TestWorkspaceSnapshotRace(t *testing.T) {
	p, s := testProject(t)
	path := filepath.Join(p.dir, "small")
	put(t, path, "before")
	local, err := p.scan()
	if err != nil {
		t.Fatal(err)
	}
	put(t, path, "different")
	root, err := os.OpenRoot(p.dir)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	_, err = p.send(context.Background(), root, change{path: "small", local: local["small"]})
	if !errors.Is(err, syscall.EAGAIN) || s.requests.Load() != 0 {
		t.Fatalf("sent changed snapshot: %v", err)
	}
}
