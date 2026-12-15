package main

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"
)

func mustQueue(t *testing.T, p *project) *uploadQueue {
	t.Helper()
	q, err := p.loadQueue()
	if err != nil {
		t.Fatal(err)
	}
	return q
}

func TestEventQueue(t *testing.T) {
	p, s := testProject(t)
	w, err := newNotifier()
	if err != nil {
		t.Fatal(err)
	}
	defer w.close()
	q := mustQueue(t, p)
	if err = q.reconcile(w); err != nil {
		t.Fatal(err)
	}
	put(t, filepath.Join(p.dir, ".small.swp"), "ignore")
	put(t, filepath.Join(p.dir, "temp"), "revision 1")
	if err = os.Rename(filepath.Join(p.dir, "temp"), filepath.Join(p.dir, "small")); err != nil {
		t.Fatal(err)
	}
	paths := map[string]struct{}{}
	if rebuild, err := w.read(paths); err != nil || rebuild {
		t.Fatal(rebuild, err)
	}
	if err = q.refresh(paths); err != nil {
		t.Fatal(err)
	}
	q = mustQueue(t, p)
	if len(q.jobs) != 1 || q.jobs["small"].Local.Size != 10 {
		t.Fatal(q.jobs)
	}
	if err = q.run(ctx, false); err != nil || s.requests.Load() != 0 {
		t.Fatal("debounce bypassed", err)
	}
	if err = os.Remove(filepath.Join(p.dir, "small")); err != nil {
		t.Fatal(err)
	}
	paths = map[string]struct{}{}
	if rebuild, err := w.read(paths); err != nil || rebuild {
		t.Fatal(rebuild, err)
	}
	if err = q.refresh(paths); err != nil {
		t.Fatal(err)
	}
	if len(mustQueue(t, p).jobs) != 0 {
		t.Fatal("obsolete upload survived unlink")
	}
}

func TestMovedSubtree(t *testing.T) {
	p, _ := testProject(t)
	w, err := newNotifier()
	if err != nil {
		t.Fatal(err)
	}
	defer w.close()
	q := mustQueue(t, p)
	if err = q.reconcile(w); err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(t.TempDir(), "src")
	if err = os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	put(t, filepath.Join(dir, "main.cpp"), "source")
	if err = os.Rename(dir, filepath.Join(p.dir, "src")); err != nil {
		t.Fatal(err)
	}
	if rebuild, err := w.read(map[string]struct{}{}); err != nil || !rebuild {
		t.Fatal("watch rebuild not requested", err)
	}
	if err = q.reconcile(w); err != nil {
		t.Fatal(err)
	}
	if len(w.dirs) != 2 || len(q.jobs) != 2 || q.jobs["src/main.cpp"].Local.Size != 6 {
		t.Fatal(q.jobs)
	}
}

func TestDurableRetryAndReplay(t *testing.T) {
	p, s := testProject(t)
	put(t, filepath.Join(p.dir, "small"), "new")
	s.stale.Store(true)
	if err := p.push(ctx); !errors.Is(err, syscall.ESTALE) {
		t.Fatal(err)
	}
	q := mustQueue(t, p)
	job := q.jobs["small"]
	if job.Attempts != 1 || job.LastError == "" || job.Due.Before(time.Now()) {
		t.Fatal(job)
	}
	n := s.requests.Load()
	if err := q.reconcile(nil); err != nil {
		t.Fatal(err)
	}
	if err := q.run(ctx, false); err != nil || s.requests.Load() != n {
		t.Fatal("lost retry deadline", err)
	}
	s.stale.Store(false)
	if err := q.run(ctx, true); err != nil {
		t.Fatal(err)
	}
	if err := p.checkpoint("queue.json", map[string]task{"small": job}); err != nil {
		t.Fatal(err)
	}
	n = s.requests.Load()
	if err := p.push(ctx); err != nil {
		t.Fatal(err)
	}
	if len(mustQueue(t, p).jobs) != 0 || s.requests.Load() != n {
		t.Fatal("replayed acknowledged upload")
	}
}

func TestSnapshotThreshold(t *testing.T) {
	for _, size := range []int{0, 1 << 20, (1 << 20) + 1} {
		p, s := testProject(t)
		data := bytes.Repeat([]byte{0, 13, 10, 255}, size/4+1)[:size]
		put(t, filepath.Join(p.dir, "small"), string(data))
		if err := p.push(ctx); err != nil {
			t.Fatal(size, err)
		}
		want := int64(2)
		if size > 1<<20 {
			want = 3
		}
		s.mu.Lock()
		got := s.written
		s.mu.Unlock()
		if got != string(data) || s.requests.Load() != want {
			t.Fatal(size, len(got), s.requests.Load())
		}
	}
}

func BenchmarkCleanScan(b *testing.B) {
	for _, n := range []int{1000, 10000, 50000} {
		b.Run(fmt.Sprintf("files_%d", n), func(b *testing.B) {
			b.StopTimer()
			p := &project{dir: b.TempDir(), index: make(map[string]record)}
			for i := range n {
				dir := filepath.Join(p.dir, fmt.Sprintf("src%d", i/100))
				if i%100 == 0 {
					if err := os.Mkdir(dir, 0700); err != nil {
						b.Fatal(err)
					}
				}
				if err := os.WriteFile(filepath.Join(dir, fmt.Sprintf("unit%d.py", i)), nil, 0600); err != nil {
					b.Fatal(err)
				}
			}
			prev, err := p.scan()
			if err != nil {
				b.Fatal(err)
			}
			for name, s := range prev {
				p.index[name] = record{Local: s}
			}
			q := &uploadQueue{p: p, jobs: make(map[string]task)}
			b.ReportAllocs()
			b.ResetTimer()
			b.StartTimer()
			for range b.N {
				if err := q.reconcile(nil); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
