package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/hanwen/go-fuse/v2/fuse"
)

func pairCreate(t *testing.T, p *pairStore, name string) *pairHandle {
	t.Helper()
	p.begin()
	defer p.end()
	n := pairNode{p: p, e: p.Nodes[1]}
	e, err := n.makeEntry(t.Context(), name, syscall.S_IFREG|0600)
	if err != nil {
		t.Fatal(err)
	}
	h, err := p.handle(e, syscall.O_RDWR)
	if err != nil {
		t.Fatal(err)
	}
	return h
}

func pairPut(t *testing.T, h *pairHandle, b []byte, off int64) {
	t.Helper()
	if n, err := h.Write(t.Context(), b, off); err != 0 || int(n) != len(b) {
		t.Fatal(n, err)
	}
}

func pairRead(t *testing.T, h *pairHandle, n int) []byte {
	t.Helper()
	buf := make([]byte, n)
	r, code := h.Read(t.Context(), buf, 0)
	if code != 0 {
		t.Fatal(code)
	}
	b, code2 := r.Bytes(buf)
	if code2 != fuse.OK {
		t.Fatal(code2)
	}
	return b
}

func pairRestart(t *testing.T, p *pairStore) *pairStore {
	t.Helper()
	p.close()
	q, err := openPair(t.Context(), p.api, p.state, p.Folder, p.budget, p.delay)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(q.close)
	return q
}

func TestPairInlineAndSpill(t *testing.T) {
	ctx := t.Context()
	p, calls := pairFixture(t, 0)
	a := pairCreate(t, p, "notes")
	b, err := p.handle(a.e, syscall.O_RDONLY)
	if err != nil {
		t.Fatal(err)
	}
	pairPut(t, a, []byte("abc"), 2)
	if p.log.durable == p.log.used {
		t.Fatal("expected write staged in WAL")
	}
	if a.Flush(ctx) != 0 || p.log.durable != p.log.used {
		t.Fatal("flush did not force WAL")
	}
	if got := pairRead(t, b, 9); !bytes.Equal(got, []byte{0, 0, 'a', 'b', 'c'}) {
		t.Fatal(got)
	}
	j := p.nextJob(time.Now())
	pairPut(t, a, []byte("z"), pairInlineLimit)
	if string(j.inline) != "\x00\x00abc" || p.current(j) || p.inline != 0 || a.e.Inline != nil {
		t.Fatal("invalidated snapshot or spill")
	}
	if a.Fsync(ctx, 0) != 0 {
		t.Fatal("blob fsync")
	}
	got := pairRead(t, b, pairInlineLimit+2)
	if len(got) != pairInlineLimit+1 || got[pairInlineLimit] != 'z' || !bytes.Equal(got[:5], j.inline) {
		t.Fatal("handle did not follow spill")
	}
	a.Release(ctx)
	b.Release(ctx)
	q := pairRestart(t, p)
	e := q.Nodes[a.e.Ino]
	data, err := os.ReadFile(q.blob(e.Ino))
	if err != nil || !bytes.Equal(data, got) || !e.Dirty || calls.Load() != 2 {
		t.Fatal("lost blob or unexpectedly connected", err)
	}
}

func TestPairInlineTruncateAndUnlinkedSpill(t *testing.T) {
	ctx := t.Context()
	p, _ := pairFixture(t, time.Second)
	h := pairCreate(t, p, ".notes.swp")
	pairPut(t, h, []byte("abcdefgh"), 0)
	p.begin()
	err := p.truncate(h.e, h, 0)
	p.end()
	if err != nil || h.Flush(ctx) != 0 {
		t.Fatal(err)
	}
	h.Release(ctx)
	q := pairRestart(t, p)
	e := q.Nodes[h.e.Ino]
	if e.Inline == nil || e.size != 0 || !e.Private || e.Dirty {
		t.Fatal("lost empty private inode")
	}
	w, err := q.handle(e, syscall.O_RDWR)
	if err != nil {
		t.Fatal(err)
	}
	pairPut(t, w, []byte("swap"), 0)
	n := &pairNode{p: q, e: q.Nodes[1]}
	if n.Unlink(ctx, e.Name) != 0 {
		t.Fatal("unlink")
	}
	pairPut(t, w, []byte("tail"), pairInlineLimit)
	if !bytes.Equal(pairRead(t, w, 4), []byte("swap")) || q.inline != 0 {
		t.Fatal("lost unlinked contents")
	}
	w.Release(ctx)
	if _, err := os.Stat(q.blob(e.Ino)); !os.IsNotExist(err) {
		t.Fatal("orphan acquired a path")
	}
	if pairRestart(t, q).Nodes[e.Ino] != nil {
		t.Fatal("resurrected unlink")
	}
}

func TestPairCrossDirectoryReplay(t *testing.T) {
	ctx := t.Context()
	p, calls := pairFixture(t, 0)
	h := pairCreate(t, p, ".draft.swp")
	pairPut(t, h, []byte("dirty"), 0)
	h.Release(ctx)
	root := &pairNode{p: p, e: p.Nodes[1]}
	p.begin()
	dir, err := root.makeEntry(ctx, "project", syscall.S_IFDIR|0700)
	p.end()
	if err != nil {
		t.Fatal(err)
	}
	to := &pairNode{p: p, e: dir}
	if root.Rename(ctx, h.e.Name, root, "doc", 0) != 0 || root.Rename(ctx, "doc", to, "moved", 0) != 0 {
		t.Fatal("rename")
	}
	q := pairRestart(t, p)
	e := q.Nodes[h.e.Ino]
	s := q.Nodes[1].Children["doc"]
	if e.Parent != dir.Ino || !e.Dirty || e.Private || string(e.Inline) != "dirty" || q.slot(e).Base.ID != "" ||
		s.Ino != 0 || s.Base.ID != "f1" || calls.Load() != 2 {
		t.Fatal("lost path-specific state")
	}
	recreated := pairCreate(t, q, "doc")
	if q.slot(recreated.e).Base.ID != "f1" {
		t.Fatal("forgot retained ID")
	}
	recreated.Release(ctx)
}

func TestPairJournalRotation(t *testing.T) {
	ctx := t.Context()
	p, _ := pairFixture(t, 0)
	h := pairCreate(t, p, ".log.swp")
	old := p.log.file.Name()
	b := bytes.Repeat([]byte("x"), pairInlineLimit)
	for i := range 210 {
		b[0] = byte(i)
		pairPut(t, h, b, 0)
	}
	if h.Fsync(ctx, 0) != 0 || old == p.log.file.Name() {
		t.Fatal("no durable rotation")
	}
	h.Release(ctx)
	if _, err := os.Stat(old); !os.IsNotExist(err) {
		t.Fatal("old generation not retired")
	}
	q := pairRestart(t, p)
	e := q.Nodes[h.e.Ino]
	if !bytes.Equal(e.Inline, b) || q.inline != len(b) || !e.Private {
		t.Fatal("rotation lost data")
	}

	if err := os.Mkdir(filepath.Join(q.state, "index.json.tmp"), 0700); err != nil {
		t.Fatal(err)
	}
	q.log.used = pairCapacity
	root := &pairNode{p: q, e: q.Nodes[1]}
	if root.Unlink(ctx, e.Name) == 0 || q.failure == nil {
		t.Fatal("accepted failed checkpoint")
	}
	r := pairRestart(t, q)
	if !bytes.Equal(r.Nodes[e.Ino].Inline, b) {
		t.Fatal("selected orphan WAL")
	}
}

func TestPairInterruptedFrame(t *testing.T) {
	p, _ := pairFixture(t, 0)
	h := pairCreate(t, p, "doc2")
	pairPut(t, h, []byte("synced"), 0)
	if h.Fsync(t.Context(), 0) != 0 {
		t.Fatal("fsync")
	}
	off := p.log.used
	pairPut(t, h, bytes.Repeat([]byte("z"), 8192), 0)
	h.Release(t.Context())
	path := p.log.file.Name()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	sealFrame(b[off:off+pairPage], ^uint32(off+1))
	clear(b[off+2*pairPage:])
	if err := os.WriteFile(path, b, 0600); err != nil {
		t.Fatal(err)
	}
	q := pairRestart(t, p)
	if string(q.Nodes[h.e.Ino].Inline) != "synced" {
		t.Fatal("lost previous commit")
	}
	pairCreate(t, q, "next").Release(t.Context())
	if q.log.file.Name() == path || pairRestart(t, q).Nodes[1].Children["next"] == nil {
		t.Fatal("reused interrupted log")
	}
	for _, i := range []int{off + pairHeader, len(b) - 1} {
		b[i] ^= 1
		if _, err := replayPair(&pairIndex{Nodes: map[uint64]*pairEntry{1: {Ino: 1, Mode: syscall.S_IFDIR}}}, filepath.Base(path), b); err == nil {
			t.Fatal("accepted damaged prefix or trailing data")
		}
		b[i] ^= 1
	}
}

func TestPairJournalDamage(t *testing.T) {
	p, calls := pairFixture(t, 0)
	h := pairCreate(t, p, "doc2")
	pairPut(t, h, bytes.Repeat([]byte("z"), 8192), 0)
	if h.Flush(t.Context()) != 0 {
		t.Fatal("flush")
	}
	h.Release(t.Context())
	idx := filepath.Join(p.state, "index.json")
	path := p.log.file.Name()
	p.close()
	original, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	check := func() {
		t.Helper()
		if q, err := openPair(t.Context(), p.api, p.state, p.Folder, 0, 0); err == nil {
			q.close()
			t.Fatal("accepted damaged state")
		}
		if calls.Load() != 2 {
			t.Fatal("contacted Drive during recovery")
		}
	}
	for _, off := range []int{0, pairPage, pairPage + 4, pairPage + 8, pairPage + 30, len(original) - 1} {
		b := bytes.Clone(original)
		b[off] ^= 1
		if err := os.WriteFile(path, b, 0600); err != nil {
			t.Fatal(err)
		}
		check()
	}
	hole, torn := bytes.Clone(original), bytes.Clone(original)
	clear(hole[pairPage : 2*pairPage])
	clear(torn[p.log.used-pairPage-100:])
	for _, b := range [][]byte{original[:len(original)-1], hole, torn} {
		if err := os.WriteFile(path, b, 0600); err != nil {
			t.Fatal(err)
		}
		check()
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	check()
	if err := os.WriteFile(path, original, 0600); err != nil {
		t.Fatal(err)
	}
	snapshot, err := os.ReadFile(idx)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(idx, bytes.Replace(snapshot, []byte("isolated"), []byte("isolateX"), 1), 0600); err != nil {
		t.Fatal(err)
	}
	check()
	if err := os.Remove(idx); err != nil {
		t.Fatal(err)
	}
	check()
}

func TestPairStickyWriteFailure(t *testing.T) {
	ctx := t.Context()
	p, _ := pairFixture(t, 0)
	p.begin()
	if err := p.list(ctx, p.Nodes[1]); err != nil {
		t.Fatal(err)
	}
	p.inline = pairInlineBudget
	e := p.Nodes[p.Nodes[1].Children["doc"].Ino]
	if err := p.ensure(ctx, e, false); err != nil {
		t.Fatal(err)
	}
	h, err := p.handle(e, syscall.O_RDWR)
	if err != nil {
		t.Fatal(err)
	}
	p.end()
	p.log.file.Close()
	if count, code := h.Write(ctx, []byte("bad"), 0); code == 0 || count != 0 || p.failure == nil {
		t.Fatal("mutated without intent")
	}
	if h.Flush(ctx) == 0 || p.publishOne(ctx) {
		t.Fatal("failure did not fence publisher")
	}
	h.Release(ctx)
	q := pairRestart(t, p)
	if b, err := os.ReadFile(q.blob(e.Ino)); err != nil || string(b) != "original" || q.Nodes[e.Ino].Dirty {
		t.Fatal(err, string(b))
	}
	w := pairCreate(t, q, "new")
	pairPut(t, w, []byte("hello"), 0)
	q.log.file.Close()
	if w.Fsync(ctx, 0) == 0 || q.failure == nil || w.Flush(ctx) == 0 {
		t.Fatal("sync error lost")
	}
	w.Release(ctx)
}

func TestPairLegacyUpgrade(t *testing.T) {
	p, calls := pairFixture(t, 0)
	path := p.log.file.Name()
	p.close()
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	b, err := json.Marshal(p.pairIndex)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(p.state, "index.json"), b, 0600); err != nil {
		t.Fatal(err)
	}
	q := pairRestart(t, p)
	if q.log.file == nil || q.Folder != p.Folder || calls.Load() != 1 {
		t.Fatal("did not migrate offline")
	}
}

func TestPairDeltaSizeIndependentOfSiblings(t *testing.T) {
	p, _ := pairFixture(t, 0)
	p.begin()
	defer p.end()
	root := &pairNode{p: p, e: p.Nodes[1]}
	if err := p.list(t.Context(), root.e); err != nil {
		t.Fatal(err)
	}
	for i := range 10000 {
		root.e.Children[fmt.Sprintf("blocked-%d", i)] = &pairSlot{Blocked: true}
	}
	p.log.used = pairCapacity
	if err := p.commit(edits(root.e)); err != nil {
		t.Fatal(err)
	}
	before := p.log.used
	if _, err := root.makeEntry(t.Context(), "new", syscall.S_IFREG|0600); err != nil {
		t.Fatal(err)
	}
	if got := p.log.used - before; got != pairPage {
		t.Fatalf("create used %d WAL bytes", got)
	}
	if idx, _, _, err := readPair(p.state, p.Folder); err != nil || len(idx.Nodes[1].Children) != 10002 {
		t.Fatal("missing siblings on replay", err)
	}
}

func TestPairInlinePressureAndEviction(t *testing.T) {
	ctx := t.Context()
	p, _ := pairFixture(t, 0)
	h := pairCreate(t, p, "temp")
	root := &pairNode{p: p, e: p.Nodes[1]}
	pairPut(t, h, []byte("original"), 0)
	if h.Flush(ctx) != 0 {
		t.Fatal("flush")
	}
	h.Release(ctx)
	if root.Rename(ctx, "temp", root, "doc", 0) != 0 {
		t.Fatal("replace")
	}
	p.begin()
	p.trim()
	h.e.Dirty = false
	if err := p.commit(edits(h.e)); err != nil {
		t.Fatal(err)
	}
	p.trim()
	p.end()
	if p.inline != 0 || h.e.Cached || h.e.Inline != nil {
		t.Fatal("clean inline eviction")
	}
	q := pairRestart(t, p)
	e := q.Nodes[h.e.Ino]
	q.begin()
	if err := q.ensure(ctx, e, false); err != nil {
		t.Fatal(err)
	}
	q.end()
	if !e.Cached || string(e.Inline) != "original" || q.inline != 8 || e.size != 8 {
		t.Fatal("redownload")
	}
	w := pairCreate(t, q, ".draft.swp")
	q.inline = pairInlineBudget
	pairPut(t, w, []byte("x"), 0)
	if w.Flush(ctx) != 0 || w.e.Inline != nil || q.inline != pairInlineBudget {
		t.Fatal("failed to spill under pressure")
	}
	w.Release(ctx)
}

func TestPairBufferedBarriers(t *testing.T) {
	ctx := t.Context()
	p, _ := pairFixture(t, 0)
	p.buffered = true
	h := pairCreate(t, p, "draft")
	defer h.Release(ctx)
	pairPut(t, h, []byte("one"), 0)
	if h.Flush(ctx) != 0 || p.log.used == p.log.durable {
		t.Fatal("buffered close did not defer")
	}
	if h.Fsync(ctx, 0) != 0 || p.log.used != p.log.durable {
		t.Fatal("explicit fsync did not force WAL")
	}
	root := &pairNode{p: p, e: p.Nodes[1]}
	if root.Rename(ctx, "draft", root, "doc", 0) != 0 || p.log.used == p.log.durable {
		t.Fatal("expected staged rename")
	}
	if root.Fsync(ctx, nil, 0) != 0 || p.log.used != p.log.durable {
		t.Fatal("directory sync did not cover rename")
	}
	h.e.Dirty = false
	pairPut(t, h, []byte("two"), 0)
	if p.log.used != p.log.durable || !h.e.Dirty {
		t.Fatal("first dirty intent was deferred")
	}
	pairPut(t, h, []byte("!"), pairInlineLimit)
	if h.Flush(ctx) != 0 || h.e.Inline != nil {
		t.Fatal("blob flush")
	}
	if root.Unlink(ctx, "doc") != 0 || p.log.used != p.log.durable {
		t.Fatal("deferred removal of external bytes")
	}
}

func TestPairConcurrentBarriers(t *testing.T) {
	ctx := t.Context()
	p, _ := pairFixture(t, 0)
	const writers = 12
	handles := make([]*pairHandle, writers)
	for i := range handles {
		handles[i] = pairCreate(t, p, fmt.Sprintf("f%d", i))
	}
	old := p.log
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i, h := range handles {
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer h.Release(ctx)
			<-start
			for j := range 32 {
				b := bytes.Repeat([]byte{byte(i), byte(j)}, 6144)
				if n, err := h.Write(ctx, b, 0); err != 0 || int(n) != len(b) || h.Fsync(ctx, 0) != 0 || h.Flush(ctx) != 0 {
					t.Errorf("failed barrier %d/%d: %d", i, j, err)
					return
				}
			}
		}()
	}
	close(start)
	wg.Wait()
	if old == p.log || old.used != old.durable || p.log.used != p.log.durable {
		t.Fatal("generation not drained")
	}
	q := pairRestart(t, p)
	for i, h := range handles {
		if b := q.Nodes[h.e.Ino].Inline; !bytes.Equal(b, bytes.Repeat([]byte{byte(i), 31}, 6144)) {
			t.Fatal("wrong acknowledged version", i)
		}
	}
}

func TestPairReadDuringCommit(t *testing.T) {
	p, _ := pairFixture(t, 0)
	h := pairCreate(t, p, "hot")
	pairPut(t, h, []byte("original"), 0)
	if h.Flush(t.Context()) != 0 {
		t.Fatal("flush")
	}
	defer h.Release(t.Context())
	dir, err := os.Open(p.state)
	if err != nil {
		t.Fatal(err)
	}
	if err := syscall.Flock(int(dir.Fd()), syscall.LOCK_SH); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		p.begin()
		defer p.end()
		n := &pairNode{p: p, e: p.Nodes[1]}
		_, err := n.makeEntry(t.Context(), "other", syscall.S_IFREG|0600)
		done <- err
	}()
	defer func() {
		dir.Close()
		if err := <-done; err != nil {
			t.Error(err)
		}
	}()
	read := make(chan error, 1)
	go func() {
		for {
			p.mu.Lock()
			root := p.Nodes[1]
			waiting := root.Children["other"] != nil
			p.mu.Unlock()
			if waiting {
				break
			}
			time.Sleep(time.Millisecond)
		}
		n := &pairNode{p: p, e: h.e}
		f, _, code := n.Open(t.Context(), syscall.O_RDONLY)
		if code != 0 {
			read <- code
			return
		}
		r := f.(*pairHandle)
		defer r.Release(t.Context())
		data, code := r.Read(t.Context(), make([]byte, 8), 0)
		if code != 0 {
			read <- code
			return
		}
		b, _ := data.Bytes(nil)
		if string(b) != "original" {
			read <- fmt.Errorf("hot read: %q", b)
			return
		}
		read <- nil
	}()
	select {
	case err := <-read:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("hot read stalled behind commit")
	}
}
