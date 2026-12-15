package main

import (
	"errors"
	"io"
	"net/http"
	"os"
	"strings"
	"syscall"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

func autoFixture(t *testing.T) (*pairStore, *changeMock) {
	t.Helper()
	v, s := mutationVolume(t)
	for _, id := range []string{"file", "other"} {
		f := s.objects[id]
		f.MD5Checksum = "content"
		s.objects[id] = f
	}
	p, err := openPair(t.Context(), v.api, t.TempDir(), autoID([]byte("first")), 0, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(p.close)
	defer p.begin().end()
	if err := p.list(t.Context(), p.Nodes[1]); err != nil {
		t.Fatal(err)
	}
	return p, s
}

func TestAutoReplay(t *testing.T) {
	p, s := autoFixture(t)
	root := &pairNode{p: p, e: p.Nodes[1]}
	ctx := t.Context()
	if code := root.Rename(ctx, "doc", root, "first", unix.RENAME_NOREPLACE); code != 0 {
		t.Fatal(code)
	}
	if code := root.Rename(ctx, "first", root, "second", 0); code != 0 {
		t.Fatal(code)
	}
	// A checkpoint inside the sequence must preserve every action.
	p.log.used = pairCapacity
	if code := root.Unlink(ctx, "second"); code != 0 {
		t.Fatal(code)
	}
	if _, _, _, err := readPair(p.state, autoID([]byte("second"))); err == nil {
		t.Fatal("changed account accepted")
	}
	q := pairRestart(t, p)
	if len(q.Changes) != 3 || !q.publishOne(ctx) || len(q.Changes) != 2 {
		t.Fatal("lost action")
	}
	r := pairRestart(t, q)
	if !r.publishOne(ctx) || !r.publishOne(ctx) || len(r.Changes) != 0 {
		t.Fatal("chain stalled")
	}
	final := pairRestart(t, r)
	if len(final.Changes) != 0 || final.publishOne(ctx) {
		t.Fatal("retired action replayed")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if f := s.objects["other"]; !f.Trashed || f.Name != "second" || s.patches != 3 {
		t.Fatal(f, s.patches)
	}
}

func TestAutoInFlightAndConflict(t *testing.T) {
	p, s := autoFixture(t)
	root := &pairNode{p: p, e: p.Nodes[1]}
	ctx := t.Context()
	if code := root.Rename(ctx, "doc", root, "new", 0); code != 0 {
		t.Fatal(code)
	}
	job := p.changeBatch(time.Now())[0]
	ack, err := p.api.syncChange(ctx, job.change, job.parent)
	if err != nil {
		t.Fatal(err)
	}
	// Local rm overtakes a move while its acknowledgement is outstanding.
	if code := root.Unlink(ctx, "new"); code != 0 {
		t.Fatal(code)
	}
	p.begin()
	p.commit(p.finishChange(job.change, ack, nil))
	p.end()
	if !p.publishOne(ctx) || len(p.Changes) != 0 {
		t.Fatal("lost follow-up trash")
	}
	if code := root.Unlink(ctx, "test_md.swp"); code != 0 {
		t.Fatal(code)
	}
	s.mu.Lock()
	f := s.objects["file"]
	f.MD5Checksum = "external"
	s.objects["file"] = f
	s.mu.Unlock()
	if !p.publishOne(ctx) || len(p.Changes) != 1 {
		t.Fatal("expected pending conflict")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.objects["file"].Trashed || !s.objects["other"].Trashed {
		t.Fatal("wrong ID trashed")
	}
}

func TestAutoQuota(t *testing.T) {
	for _, tt := range []struct {
		code   int
		reason string
		want   error
	}{
		{403, "forbidden", syscall.EACCES}, {403, "userRateLimitExceeded", syscall.EAGAIN}, {429, "", syscall.EAGAIN},
	} {
		r := &http.Response{StatusCode: tt.code, Header: http.Header{"Retry-After": {"5"}}, Body: io.NopCloser(strings.NewReader(`{"error":{"errors":[{"reason":"` + tt.reason + `"}]}}`))}
		now := time.Now()
		err := driveLimit(r)
		if !errors.Is(err, tt.want) {
			t.Fatal(err)
		}
		p := pairStore{pairIndex: pairIndex{RootID: "canonical"}}
		p.retryAt(err, 1)
		if tt.want == syscall.EAGAIN && p.resume.Before(now.Add(5*time.Second)) {
			t.Fatal("Retry-After ignored")
		}
		if tt.want == syscall.EACCES && !p.resume.IsZero() {
			t.Fatal("normal 403 throttled all requests")
		}
	}
}

func TestAutoOptions(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	for _, args := range [][]string{
		{"--my-drive", "--write-back", "--buffered", "mnt"},
		{"--my-drive", "--folder", "id", "--status"},
		{"--folder", "root", "--write-back", "mnt"},
		{"--my-drive", "mnt"},
	} {
		if err := runPair(args); err == nil || !strings.Contains(err.Error(), "usage:") {
			t.Fatal(args, err)
		}
	}
	if _, err := os.Stat(os.Getenv("HOME") + "/.drivepair"); !os.IsNotExist(err) {
		t.Fatal("invalid flags created state")
	}
}
