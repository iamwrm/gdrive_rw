package main

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func mirrorProject(t *testing.T) (*project, *fake) {
	t.Helper()
	p, s := testProject(t)
	put(t, filepath.Join(p.dir, "small"), "test")
	for path, r := range p.index {
		full := filepath.Join(p.dir, path)
		k, err := objectKey(full)
		if err != nil {
			t.Fatal(err)
		}
		r.Key = k
		if path != "." {
			fi, err := os.Stat(full)
			if err != nil {
				t.Fatal(err)
			}
			r.Local = signature(fi)
		}
		p.index[path] = r
	}
	return p, s
}

func TestMirrorGraceRestore(t *testing.T) {
	p, s := mirrorProject(t)
	path := filepath.Join(p.dir, "small")
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	q := mustQueue(t, p)
	if err := q.reconcile(nil); err != nil {
		t.Fatal(err)
	}
	q = mustQueue(t, p)
	job := q.jobs["small"]
	if !job.Remove || job.Due.Before(time.Now()) {
		t.Fatal("missing grace period")
	}
	if err := q.run(ctx, false); err != nil {
		t.Fatal(err)
	}
	if err := p.push(ctx); err == nil {
		t.Fatal("manual push bypassed grace")
	}
	put(t, path, "restored")
	if err := q.reconcile(nil); err != nil {
		t.Fatal(err)
	}
	if q.jobs["small"].Remove || s.requests.Load() != 0 {
		t.Fatal("unsafe removal after restore")
	}
}

func TestMirrorRootReplacement(t *testing.T) {
	p, s := mirrorProject(t)
	if err := os.Rename(p.dir, p.dir+".saved"); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(p.dir, 0700); err != nil {
		t.Fatal(err)
	}
	q := mustQueue(t, p)
	if err := q.reconcile(nil); err != nil {
		t.Fatal(err)
	}
	q.jobs["small"] = task{Remove: true}
	if err := q.run(ctx, true); err == nil || s.requests.Load() != 0 {
		t.Fatal("replacement not refused")
	}
}

func TestMirrorBulkGuard(t *testing.T) {
	p, s := mirrorProject(t)
	for i := 0; i < 21; i++ {
		p.index[string(rune('a'+i))] = record{Remote: item{ID: "fake"}}
	}
	q := mustQueue(t, p)
	if err := q.reconcile(nil); err != nil {
		t.Fatal(err)
	}
	for path := range q.jobs {
		q.jobs[path] = task{Remove: true}
	}
	if err := q.run(ctx, true); err == nil || s.requests.Load() != 0 {
		t.Fatal("bulk removal not refused")
	}
}
