package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

func TestUploadReservation(t *testing.T) {
	for _, ids := range [][]string{{"a"}, {"a", ""}, {"a", "a"}, {"a", "b", "c"}} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			json.NewEncoder(w).Encode(map[string]any{"ids": ids})
		}))
		d := drive{srv.Client(), srv.URL, make(chan struct{}, 1)}
		jobs := []*pairJob{{}, {}}
		err := d.reserveJobs(t.Context(), jobs)
		srv.Close()
		if err != syscall.EIO || jobs[0].reserved != "" || jobs[1].reserved != "" {
			t.Fatal("accepted invalid IDs", ids)
		}
	}
}

func TestUploadPreflight(t *testing.T) {
	p, s := autoFixture(t)
	ctx := t.Context()
	p.delay = 0
	dir := pairNode{p: p, e: p.Nodes[p.Nodes[1].Children["dir"].Ino]}
	p.begin()
	for _, name := range []string{"a", "b"} {
		if _, err := dir.makeEntry(ctx, name, syscall.S_IFREG|0600); err != nil {
			t.Fatal(err)
		}
	}
	p.end()
	var ancestors, lists, reservations atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		enc := json.NewEncoder(w)
		switch r.URL.Path {
		case files + "/dir":
			f := s.objects["dir"]
			if ancestors.Add(1) > 1 {
				f.Name = "moved"
			}
			enc.Encode(f)
		case files + "/generateIds":
			if r.URL.Query().Get("count") != "2" {
				t.Error("wrong ID count")
			}
			reservations.Add(1)
			enc.Encode(map[string]any{"ids": []string{"one", "two"}})
		case files:
			lists.Add(1)
			enc.Encode(map[string]any{"files": []item{{ID: "x", Name: "a", Parents: []string{"dir"}}, {ID: "y", Name: "b", Parents: []string{"dir"}}}})
		default:
			t.Error("unexpected request", r.URL)
			w.WriteHeader(500)
		}
	}))
	defer srv.Close()
	p.api.base = srv.URL
	if !p.publishOne(ctx) || ancestors.Load() != 1 || lists.Load() != 1 || reservations.Load() != 1 {
		t.Fatal("preflight was not shared")
	}
	q := pairRestart(t, p)
	seen := map[string]bool{}
	for _, e := range q.dirty {
		slot := q.slot(e)
		if e.LastError != syscall.EEXIST.Error() || seen[slot.Reserved] || slot.Reserved == "" || slot.Sent == "" {
			t.Fatal("lost conflict or reservation", slot)
		}
		seen[slot.Reserved] = true
		e.Due = time.Time{}
	}
	if len(seen) != 2 || !q.publishOne(ctx) || ancestors.Load() != 2 || lists.Load() != 1 || reservations.Load() != 1 {
		t.Fatal("reused stale ancestor or requested new IDs")
	}
}

func TestUploadBatchIntent(t *testing.T) {
	p, _ := autoFixture(t)
	p.delay = 0
	var jobs []*pairJob
	for _, name := range []string{"a", "b", "c"} {
		pairCreate(t, p, name).Release(t.Context())
		j := p.nextJob(time.Now(), jobs...)
		j.reserved, j.sum = name+"-id", name+"-hash"
		jobs = append(jobs, j)
	}
	jobs[1].generation++
	before := p.log.used
	if got := p.recordUploads(jobs); len(got) != 2 || jobs[1].err != syscall.EAGAIN {
		t.Fatal("did not isolate stale job")
	}
	if p.log.used != before+pairPage || p.log.durable != p.log.used {
		t.Fatal("expected one durable intent record")
	}
	q := pairRestart(t, p)
	for i, j := range jobs {
		slot := q.Nodes[1].Children[j.name]
		if i == 1 {
			if slot.Reserved != "" || slot.Sent != "" {
				t.Fatal("persisted stale job")
			}
		} else if slot.Reserved != j.reserved || slot.Sent != j.sum {
			t.Fatal("lost reservation on replay")
		}
	}
}

func TestUploadFinalVersion(t *testing.T) {
	p, s := autoFixture(t)
	ctx := t.Context()
	p.delay = 0
	p.begin()
	for _, name := range []string{"doc", "test_md.swp"} {
		e := p.Nodes[p.Nodes[1].Children[name].Ino]
		if err := p.ensure(ctx, e, true); err != nil {
			t.Fatal(err)
		}
	}
	p.end()
	var lists, reads atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		enc := json.NewEncoder(w)
		switch r.URL.Path {
		case files:
			lists.Add(1)
			enc.Encode(map[string]any{"files": []item{s.objects["file"], s.objects["other"]}})
		case files + "/file", files + "/other":
			reads.Add(1)
			f := s.objects[r.URL.Path[len(files)+1:]]
			f.Version, f.MD5Checksum = "2", "external"
			enc.Encode(f)
		default:
			t.Error("unexpected request", r.URL)
			w.WriteHeader(500)
		}
	}))
	defer srv.Close()
	p.api.base = srv.URL
	if !p.publishOne(ctx) || lists.Load() != 1 || reads.Load() != 2 || len(p.dirty) != 2 {
		t.Fatal("missing grouped query or final version check")
	}
	for _, e := range p.dirty {
		if e.LastError != syscall.ESTALE.Error() {
			t.Fatal(e.LastError)
		}
	}
}
