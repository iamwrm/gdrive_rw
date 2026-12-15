package main

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"

	"golang.org/x/sys/unix"
)

// index.json points to exactly one WAL generation. The old single-file
// format is accepted on input; old binaries reject the new envelope.
type pairCheckpoint struct {
	Format  int
	Journal string
	Index   json.RawMessage
	CRC32C  uint32
}

type pairJournal struct {
	file          *os.File
	wait          *sync.Cond
	used, durable int
	syncing       bool
	err           error
}

func newJournal(f *os.File, used int) *pairJournal {
	return &pairJournal{file: f, used: used, durable: used, wait: sync.NewCond(&sync.Mutex{})}
}

const (
	pairPage     = 4096
	pairCapacity = 1024 * pairPage
	pairHeader   = 12 // physical offset + 1, JSON length, CRC32C
)

var pairZeros [pairCapacity]byte // read-only zero pages for extent initialization and tail checks
var pairCRC = crc32.MakeTable(crc32.Castagnoli)
var errPairJournal = errors.New("invalid fs journal; preserve state for recovery")

// One operation is one redo record. Never serialize a parent's entire
// Children map for a single name. A nil link value removes that name.
type pairDelta struct {
	Change *pairChange `json:",omitempty"`
	Done   uint64      `json:",omitempty"`
	Next   uint64
	Nodes  []*pairEntry `json:",omitempty"`
	Links  []pairLink   `json:",omitempty"`
	Remove uint64       `json:",omitempty"`
}

type pairLink struct {
	Parent uint64
	Name   string
	Slot   *pairSlot
}

func edits(entries ...*pairEntry) (d pairDelta) {
	for _, e := range entries {
		d.node(e)
	}
	return d
}

func (d *pairDelta) node(e *pairEntry) {
	v := *e
	v.Children = nil
	d.Nodes = append(d.Nodes, &v)
}

func (d *pairDelta) link(parent *pairEntry, name string) {
	d.Links = append(d.Links, pairLink{parent.Ino, name, parent.Children[name]})
}

func (d *pairDelta) apply(idx *pairIndex) error {
	if d.Next < idx.Next || idx.Nodes == nil {
		return errPairJournal
	}
	idx.Next = d.Next
	delete(idx.Changes, d.Done)
	if d.Change != nil {
		idx.enqueue(d.Change)
	}
	delete(idx.Nodes, d.Remove) // zero is never an inode
	for _, e := range d.Nodes {
		if e == nil {
			return errPairJournal
		}
		if old := idx.Nodes[e.Ino]; old != nil {
			e.Children = old.Children
		}
		idx.Nodes[e.Ino] = e
	}
	for _, l := range d.Links {
		parent := idx.Nodes[l.Parent]
		if parent == nil || !parent.dir() {
			return errPairJournal
		}
		if l.Slot == nil {
			delete(parent.Children, l.Name)
		} else {
			parent.setSlot(l.Name, l.Slot)
		}
	}
	return nil
}

func pairFrameSize(n int) int {
	return (n + pairHeader + pairPage - 1) &^ (pairPage - 1)
}

func pairChecksum(header, data []byte) uint32 {
	return crc32.Update(crc32.Checksum(header, pairCRC), pairCRC, data)
}

// Pages are never reused within a generation, including padding. A later
// torn write cannot touch an acknowledged record. Never guess past a hole
// or silently discard a damaged tail (it could contain dirty intent).
func replayPair(idx *pairIndex, journal string, b []byte) (int, error) {
	if len(b) != pairCapacity || len(journal) >= pairPage || string(b[:len(journal)+1]) != journal+"\x00" {
		return 0, errPairJournal
	}
	for off := pairPage; off < len(b); {
		page := b[off:]
		if binary.LittleEndian.Uint32(page) == 0 {
			if !bytes.Equal(page, pairZeros[:len(page)]) {
				return 0, errPairJournal
			}
			return off, nil
		}
		n := binary.LittleEndian.Uint32(page[4:])
		if binary.LittleEndian.Uint32(page) != uint32(off+1) || n > uint32(len(page)-pairHeader) {
			return 0, errPairJournal
		}
		frame := page[:pairFrameSize(int(n))]
		if pairChecksum(frame[:8], frame[pairHeader:]) != binary.LittleEndian.Uint32(page[8:]) {
			return 0, errPairJournal
		}
		var d pairDelta
		if json.Unmarshal(frame[pairHeader:pairHeader+int(n)], &d) != nil || d.apply(idx) != nil {
			return 0, errPairJournal
		}
		off += len(frame)
	}
	return len(b), nil
}

func readPair(state, id string) (idx pairIndex, path string, used int, err error) {
	b, err := os.ReadFile(filepath.Join(state, "index.json"))
	if err != nil {
		return idx, "", 0, err
	}
	var c pairCheckpoint
	if json.Unmarshal(b, &c) != nil {
		return idx, "", 0, errPairJournal
	}
	switch {
	case c.Format == 0 && c.Journal == "" && c.Index == nil:
		c.Index = b // original single-file index
	case c.Format == 2 && strings.HasPrefix(c.Journal, "wal-") && filepath.Base(c.Journal) == c.Journal &&
		c.CRC32C == pairChecksum([]byte(c.Journal), c.Index):
		path = filepath.Join(state, c.Journal)
	default:
		return idx, "", 0, errPairJournal
	}
	if json.Unmarshal(c.Index, &idx) != nil || idx.Folder != id || idx.Nodes == nil {
		return idx, "", 0, errors.New("invalid fs index or folder mismatch")
	}
	if path != "" {
		b, err = os.ReadFile(path)
		if err != nil {
			return idx, "", 0, fmt.Errorf("%w: %v", errPairJournal, err)
		}
		used, err = replayPair(&idx, c.Journal, b)
	}
	return idx, path, used, err
}

func (p *pairStore) load(ctx context.Context, id string, empty bool) error {
	idx, path, used, err := readPair(p.state, id)
	if os.IsNotExist(err) {
		entries, scanErr := os.ReadDir(p.state)
		if scanErr != nil {
			return scanErr
		}
		for _, entry := range entries {
			if entry.Name() != "lock" && entry.Name() != "data" {
				empty = false
			}
		}
		if !empty {
			return errors.New("missing fs index; preserve existing data for manual recovery")
		}
		auto := strings.HasPrefix(id, "root:")
		lookup := id
		if auto {
			lookup = "root"
		}
		root, err := p.api.meta(ctx, lookup)
		if err != nil {
			return err
		}
		if auto {
			if root.ID == "" || !root.dir() || len(root.Parents) != 0 {
				return errors.New("invalid My Drive root")
			}
		} else if root.ID != id || !root.dir() || len(root.Parents) != 1 || pairSkip(root.Name) {
			return errors.New("choose an ordinary, exclusively owned subfolder by ID")
		}
		idx = pairIndex{Folder: id, Next: 2, Nodes: map[uint64]*pairEntry{
			1: {Ino: 1, Name: root.Name, Mode: syscall.S_IFDIR | 0700, Modified: root.ModifiedTime},
		}}
		if auto {
			idx.RootID = root.ID
		}
	} else if err != nil {
		return err
	}
	p.pairIndex = idx
	if err := p.validate(); err != nil {
		return err
	}
	if path == "" {
		defer p.begin().end()
		return p.commit(pairDelta{})
	}
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		return err
	}
	p.log = newJournal(f, used)
	// A complete record may have reached the page cache just before SIGKILL.
	// Make it durable before relying on it (especially before blob deletion).
	return errors.Join(f.Sync(), p.dir.Sync())
}

func (p *pairStore) close() {
	if p.log != nil {
		p.log.file.Close()
	}
	if p.dir != nil {
		p.dir.Close()
	}
	p.lock.Close()
}

// Materialize the extent, not just fallocate: fdatasync of an extending
// write or an unwritten extent otherwise forces an ext4 journal commit.
func (p *pairStore) checkpoint() error {
	// Drain the old generation before switching. No more appends can
	// reach it; a late waiter observes its completed barrier or failure.
	if err := p.log.force(); err != nil {
		return err
	}
	data, err := json.Marshal(p.pairIndex)
	if err != nil {
		return err
	}
	f, err := os.CreateTemp(p.state, "wal-")
	if err != nil {
		return err
	}
	name := filepath.Base(f.Name())
	if _, err = f.Write(pairZeros[:]); err == nil {
		_, err = f.WriteAt([]byte(name), 0)
	}
	if err == nil {
		err = errors.Join(f.Sync(), p.dir.Sync())
	}
	if err == nil {
		c := pairCheckpoint{Format: 2, Journal: name, Index: data, CRC32C: pairChecksum([]byte(name), data)}
		err = (&project{state: p.state}).checkpoint("index.json", c)
	}
	if err != nil {
		// A failed directory sync leaves the winning generation uncertain.
		f.Close()
		return err
	}
	if old := p.log; old != nil {
		old.file.Close()
		os.Remove(old.file.Name())
	}
	p.log = newJournal(f, pairPage)
	return nil
}

func (p *pairStore) appendDelta(d pairDelta) error {
	if p.log == nil {
		return p.checkpoint()
	}
	d.Next = p.Next
	data, err := json.Marshal(d)
	if err != nil {
		return err
	}
	size := pairFrameSize(len(data))
	off := p.log.used
	if size > pairCapacity-off {
		// The in-memory index already contains the entire operation.
		return p.checkpoint()
	}
	frame := make([]byte, size)
	binary.LittleEndian.PutUint32(frame, uint32(off+1))
	binary.LittleEndian.PutUint32(frame[4:], uint32(len(data)))
	copy(frame[pairHeader:], data)
	binary.LittleEndian.PutUint32(frame[8:], pairChecksum(frame[:8], frame[pairHeader:]))
	if _, err = p.log.file.WriteAt(frame, int64(off)); err != nil {
		return err
	}
	j := p.log
	j.wait.L.Lock()
	defer j.wait.L.Unlock()
	j.used += size
	return j.err
}

// A waiter needs only its own prefix. Capture the upper bound before
// fdatasync: appends racing the syscall belong to the next batch.
func (j *pairJournal) force() error {
	if j == nil { // First checkpoint, no old log to drain.
		return nil
	}
	j.wait.L.Lock()
	defer j.wait.L.Unlock()
	for want := j.used; j.err == nil && j.durable < want; {
		if j.syncing {
			j.wait.Wait()
			continue
		}
		j.syncing = true
		to := j.used
		j.wait.L.Unlock()
		err := unix.Fdatasync(int(j.file.Fd()))
		j.wait.L.Lock()
		j.err, j.syncing = err, false
		if err == nil {
			j.durable = to
		}
		j.wait.Broadcast()
	}
	return j.err
}

// Only at the end of a mutation: state is visible, but the reply must
// wait for durability. Never drop writer across a write-ahead intent.
func (p *pairStore) barrier(required bool) error {
	if p.failure != nil || (!required && p.buffered) {
		return p.failure
	}
	j := p.log
	p.end()
	err := j.force()
	p.begin()
	return p.fail(err)
}

func (p *pairStore) fail(err error) error {
	if err != nil && p.failure == nil {
		p.failure = err
		fmt.Fprintln(os.Stderr, "fs commit failed; stop and inspect state:", err)
	}
	return p.failure
}

func (p *pairStore) commit(ds ...pairDelta) error { return p.record(true, ds...) }

func (p *pairStore) record(durable bool, ds ...pairDelta) error {
	if p.failure != nil || len(ds) == 0 {
		return p.failure
	}
	// writer pins the namespace and immutable payloads. Hot readers
	// can still update unexported open counts and access times.
	p.mu.Unlock()
	fd := int(p.dir.Fd())
	err := unix.Flock(fd, unix.LOCK_EX)
	if err == nil {
		for _, d := range ds {
			err = p.appendDelta(d)
			if err != nil || p.log.used == pairPage {
				break // a checkpoint already includes the whole batch
			}
		}
		if err == nil && durable {
			err = p.log.force()
		}
		err = errors.Join(err, unix.Flock(fd, unix.LOCK_UN))
	}
	p.mu.Lock()
	return p.fail(err)
}
