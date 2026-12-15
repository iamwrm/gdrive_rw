package main

import (
	"fmt"
	"syscall"
	"testing"
	"time"
)

func TestBatchRestart(t *testing.T) {
	ctx := t.Context()
	for _, rotate := range []bool{false, true} {
		t.Run(fmt.Sprint("rotate=", rotate), func(t *testing.T) {
			p, s := autoFixture(t)
			root := &pairNode{p: p, e: p.Nodes[1]}
			if root.Unlink(ctx, "doc") != 0 || root.Unlink(ctx, "test_md.swp") != 0 {
				t.Fatal("unlink")
			}
			q := pairRestart(t, p)
			if len(q.changeBatch(time.Now())) != 2 {
				t.Fatal("independent jobs not rebuilt")
			}
			s.mu.Lock()
			f := s.objects["file"]
			f.MD5Checksum = "conflict"
			s.objects["file"] = f
			s.mu.Unlock()
			if rotate {
				q.log.used = pairCapacity - pairPage
			}
			if !q.publishOne(ctx) || q.failure != nil || q.log.used != q.log.durable {
				t.Fatal("group commit", q.failure)
			}
			r := pairRestart(t, q)
			if len(r.Changes) != 1 || r.order.Len() != 1 || len(r.byID["file"]) != 1 ||
				r.byID["file"][0].Attempts != 1 || r.publishOne(ctx) {
				t.Fatal("retry not isolated")
			}
			s.mu.Lock()
			defer s.mu.Unlock()
			if !s.objects["other"].Trashed || s.objects["file"].Trashed || s.patches != 1 {
				t.Fatal("wrong remote result")
			}
		})
	}
}

func TestDelayedHead(t *testing.T) {
	p, _ := autoFixture(t)
	ctx := t.Context()
	root := &pairNode{p: p, e: p.Nodes[1]}
	if root.Rename(ctx, "doc", root, "later", 0) != 0 || root.Unlink(ctx, "later") != 0 || root.Unlink(ctx, "test_md.swp") != 0 {
		t.Fatal("schedule")
	}
	now := time.Now()
	p.byID["other"][0].Due = now.Add(time.Hour)
	if jobs := p.changeBatch(now); len(jobs) != 1 || jobs[0].change.Base.ID != "file" {
		t.Fatal("bypassed same-ID delay or stalled unrelated job")
	}
	if !p.publishOne(ctx) || p.publishOne(ctx) {
		t.Fatal("queue should wait for the move")
	}
	if jobs := p.changeBatch(now.Add(2 * time.Hour)); len(jobs) != 1 || jobs[0].change.Name != "later" {
		t.Fatal("wrong next operation")
	}
}

func TestUnforcedIntentCannotReachDrive(t *testing.T) {
	p, s := autoFixture(t)
	ctx := t.Context()
	root := &pairNode{p: p, e: p.Nodes[1]}
	if root.Unlink(ctx, "doc") != 0 {
		t.Fatal("unlink")
	}
	// Model the interval between appending and forcing an unlink.
	p.log.durable -= pairPage
	p.log.file.Close()
	if p.publishOne(ctx) || p.failure == nil {
		t.Fatal("ignored failed prefix barrier")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.patches != 0 {
		t.Fatal("PATCH escaped before local durability")
	}
}

func TestInlineFirstWriteBarrier(t *testing.T) {
	for _, flag := range []int{0, syscall.O_DSYNC} {
		p, _ := pairFixture(t, 0)
		p.begin()
		root := p.Nodes[1]
		if err := p.list(t.Context(), root); err != nil {
			t.Fatal(err)
		}
		e := p.Nodes[root.Children["doc"].Ino]
		if err := p.ensure(t.Context(), e, false); err != nil {
			t.Fatal(err)
		}
		h, err := p.handle(e, uint32(syscall.O_RDWR|flag))
		p.end()
		if err != nil {
			t.Fatal(err)
		}
		pairPut(t, h, []byte("A"), 0)
		if !e.Dirty || p.log.used != p.log.durable || h.synced != e.generation {
			t.Fatal("first edit not forced")
		}
		pairPut(t, h, []byte("B"), 1)
		if flag != 0 && p.log.used != p.log.durable {
			t.Fatal("DSYNC deferred")
		}
		if h.Flush(t.Context()) != 0 || p.log.used != p.log.durable {
			t.Fatal("close skipped a newer generation")
		}
		h.Release(t.Context())
		q := pairRestart(t, p)
		if got := q.Nodes[e.Ino]; !got.Dirty || string(got.Inline) != "ABiginal" {
			t.Fatal("lost data or intent")
		}
	}
}

// Measure local selection separately from WAL and HTTP latency. Setup replays
// the same pending operations as an offline wildcard removal.
func BenchmarkTrashBatch(b *testing.B) {
	for _, n := range []int{10, 1000, 10000} {
		b.Run(fmt.Sprint(n), func(b *testing.B) {
			p := &pairStore{trashWidth: 4, pairIndex: pairIndex{Next: 2}}
			for i := range n {
				p.schedule(&pairDelta{}, item{ID: fmt.Sprint(i)}, 0, "")
			}
			now := time.Now()
			b.ReportAllocs()
			for b.Loop() {
				if len(p.changeBatch(now)) != 4 {
					b.Fatal("wrong batch size")
				}
			}
		})
	}
}
