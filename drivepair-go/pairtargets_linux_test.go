package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
)

func TestGroupedVacancies(t *testing.T) {
	for _, op := range []string{"move", "trash", "incomplete", "unknown"} {
		t.Run(op, func(t *testing.T) {
			p, s := autoFixture(t)
			name := `what's\new`
			jobs := []changeJob{
				{change: &pairChange{Base: s.objects["file"], Parent: 1, Name: name}, parent: "root"},
				{change: &pairChange{Base: s.objects["other"], Parent: 2, Name: name}, parent: "dir"},
			}
			want := `trashed = false and (('root' in parents and name = 'what\'s\\new') or ('dir' in parents and name = 'what\'s\\new'))`
			conflict := item{ID: "occupied", Name: name, Parents: []string{"root"}}
			blocked := syscall.EEXIST
			if op == "trash" {
				s.objects["empty"] = item{ID: "empty", Name: "empty", Parents: []string{"root"}, MimeType: folder, Version: "1"}
				jobs = []changeJob{{change: &pairChange{Base: s.objects["dir"]}}, {change: &pairChange{Base: s.objects["empty"]}}}
				want = `trashed = false and (('dir' in parents) or ('empty' in parents))`
				conflict = item{ID: "hidden", Name: "sheet", MimeType: "application/vnd.google-apps.spreadsheet", Parents: []string{"dir"}}
				blocked = syscall.ENOTEMPTY
			}
			var pages atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != files {
					s.ServeHTTP(w, r)
					return
				}
				pages.Add(1)
				q := r.URL.Query()
				if q.Get("q") != want {
					t.Error(q.Get("q"))
				}
				if q.Get("pageToken") == "" {
					w.Write([]byte(`{"nextPageToken":"again"}`))
					return
				}
				f := conflict
				if op == "unknown" {
					f.Parents = nil
				}
				json.NewEncoder(w).Encode(map[string]any{"files": []item{f}, "incompleteSearch": op == "incomplete"})
			}))
			defer srv.Close()
			p.api.base = srv.URL
			p.api.syncChanges(t.Context(), jobs)
			s.mu.Lock()
			defer s.mu.Unlock()
			if pages.Load() != 2 {
				t.Fatalf("list pages: %d", pages.Load())
			}
			if op == "unknown" || op == "incomplete" {
				if jobs[0].err != syscall.EIO || jobs[1].err != syscall.EIO || s.patches != 0 {
					t.Fatal("unsafe vacancy", jobs, s.patches)
				}
				return
			}
			if jobs[0].err != blocked || jobs[1].err != nil || jobs[1].ack.ID != jobs[1].change.Base.ID || s.patches != 1 {
				t.Fatal("wrong patch", jobs, s.patches)
			}
		})
	}
}

func TestListTargets(t *testing.T) {
	var calls atomic.Int32
	name := strings.Repeat("界", 85)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if len(r.RequestURI) > 2048 {
			t.Error("oversized query")
		}
		parent := "first"
		if strings.Contains(r.URL.Query().Get("q"), "'second'") {
			parent = "second"
		}
		f := item{ID: "unique", Name: name, Parents: []string{parent}}
		matches := []item{f}
		if parent == "first" {
			f.ID = "duplicate"
			matches = append(matches, f)
		}
		json.NewEncoder(w).Encode(map[string]any{"files": matches})
	}))
	defer srv.Close()
	d := &drive{srv.Client(), srv.URL, make(chan struct{}, 1)}
	targets := []driveTarget{{"first", name}, {"second", name}}
	got, err := d.listTargets(t.Context(), targets)
	if err != nil || calls.Load() != 2 || len(got) != 2 || got[targets[0]].ID != "" || got[targets[1]].ID != "unique" {
		t.Fatal(got, err, calls.Load())
	}
}
