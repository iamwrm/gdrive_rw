package main

import (
	"bytes"
	"cmp"
	"context"
	"crypto/md5"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"syscall"
	"time"
)

// One publisher orders writes to each pathname even through replacement.
// All API arguments are immutable copies, never live metadata pointers.
type pairJob struct {
	e              *pairEntry
	slot           *pairSlot
	directory      *pairEntry
	generation     uint64
	name, parent   string
	dir            bool
	ancestors      []item
	base           item
	reserved, sent string
	size           int64
	src            *os.File
	inline         []byte
}

func (p *pairStore) nextJob(now time.Time) *pairJob {
	var best *pairEntry
	for _, e := range p.Nodes {
		if !e.Dirty || e.Private || now.Before(e.Due) || (best != nil && !e.Due.Before(best.Due)) {
			continue
		}
		if p.folderID(p.Nodes[e.Parent]) != "" && (len(p.byID) == 0 || !p.changing(e)) {
			best = e
		}
	}
	if best == nil {
		return nil
	}
	s := p.slot(best)
	d := p.Nodes[best.Parent]
	j := &pairJob{e: best, generation: best.generation, slot: s, directory: d, name: best.Name, dir: best.dir(),
		parent: p.folderID(d), base: s.Base, reserved: s.Reserved, sent: s.Sent, size: best.size, inline: best.Inline}
	for d.Ino != 1 {
		j.ancestors = append(j.ancestors, p.slot(d).Base)
		d = p.Nodes[d.Parent]
	}
	if best.blob() {
		f, err := os.Open(p.blob(best.Ino))
		if err != nil {
			p.retry(best, err)
			return nil
		}
		j.src = f
	}
	return j
}

func (p *pairStore) retry(e *pairEntry, err error) {
	e.Attempts++
	e.LastError = err.Error()
	e.Due = p.retryAt(err, e.Attempts)
	fmt.Fprintf(os.Stderr, "fs: inode %d %q pending (%v); retry at %s\n", e.Ino, e.Name, err, e.Due.Format(time.RFC3339))
	p.commit(edits(e))
}

func (p *pairStore) current(j *pairJob) bool {
	return p.failure == nil && p.Nodes[j.e.Ino] == j.e && j.e.Dirty && j.e.generation == j.generation && p.slot(j.e) == j.slot
}

func (p *pairStore) publishOne(ctx context.Context) bool {
	p.begin()
	now := time.Now()
	if p.failure != nil || now.Before(p.resume) {
		p.end()
		return false
	}
	if jobs := p.changeBatch(now); len(jobs) != 0 {
		// A local unlink may still be waiting for this prefix.
		err := p.barrier(true)
		p.end()
		if err != nil {
			return false
		}
		p.sendChanges(ctx, jobs)
		return true
	}
	j := p.nextJob(now)
	var path string
	if j != nil {
		path = p.relative(j.directory, j.name)
	}
	p.end()
	if j == nil {
		return false
	}
	if j.src != nil {
		defer j.src.Close()
	}
	action, size := "UPDATE", j.size
	if j.base.ID == "" {
		action = "CREATE"
	}
	if j.dir {
		action, size = "MKDIR", -1
	}
	ack, err := p.publish(ctx, j)
	if err == nil || ctx.Err() == nil {
		p.event("PUSH", action, path, "", size, err)
	}
	defer p.begin().end()
	if err != nil {
		if p.current(j) && ctx.Err() == nil {
			p.retry(j.e, err)
		}
		return true
	}
	// The slot can now contain a newer save. Advance its Drive baseline,
	// but never clear a newer generation's dirty bit.
	if p.failure != nil || p.Nodes[j.directory.Ino] != j.directory || j.directory.Children[j.name] != j.slot {
		return true
	}
	j.slot.Base, j.slot.Reserved, j.slot.Sent = ack, "", ""
	var delta pairDelta
	delta.link(j.directory, j.name)
	if p.current(j) {
		j.e.Dirty, j.e.Attempts, j.e.LastError = false, 0, ""
		delta.node(j.e)
	}
	p.commit(delta)
	return true
}

func (p *pairStore) worker(ctx context.Context) {
	ticker := time.NewTicker(200 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
		case <-ticker.C:
		case <-p.changesReady:
			// Let adjacent unlinks share the first trash batch.
			time.Sleep(12 * time.Millisecond)
		}
		p.begin()
		stopping := ctx.Err() != nil
		if p.buffered || stopping {
			p.barrier(true)
		}
		if !stopping && p.failure == nil {
			p.trim()
		}
		p.end()
		if stopping {
			return
		}
		for range 16 {
			if ctx.Err() != nil || !p.publishOne(ctx) {
				break
			}
		}
	}
}

func (p *pairStore) snapshot(j *pairJob) (io.Reader, string, error) {
	// Blobs must be synced before ack. For immutable inline data, the
	// attempted-hash commit forces that version before the network write.
	if j.src != nil {
		if err := j.src.Sync(); err != nil {
			return nil, "", err
		}
	}
	if j.size <= MiB {
		b := j.inline
		if j.src != nil {
			b = make([]byte, j.size)
			if _, err := io.ReadFull(j.src, b); err != nil {
				return nil, "", err
			}
		}
		return bytes.NewReader(b), fmt.Sprintf("%x", md5.Sum(b)), nil
	}
	if err := reserve(p.state, j.size); err != nil {
		return nil, "", err
	}
	f, err := os.CreateTemp(p.state, "snapshot-")
	if err != nil {
		return nil, "", err
	}
	h := md5.New()
	if err = os.Remove(f.Name()); err == nil {
		_, err = io.CopyN(io.MultiWriter(f, h), j.src, j.size)
	}
	if err == nil {
		_, err = f.Seek(0, io.SeekStart)
	}
	if err != nil {
		f.Close()
		return nil, "", err
	}
	return f, fmt.Sprintf("%x", h.Sum(nil)), nil
}

func pairLocation(f item, id, name, parent string, dir bool) bool {
	return f.ID == id && f.dir() == dir && f.at(parent, name)
}

func (p *pairStore) publish(ctx context.Context, j *pairJob) (item, error) {
	var body io.Reader
	sum := "mkdir"
	var err error
	if !j.dir {
		body, sum, err = p.snapshot(j)
		if err != nil {
			return item{}, err
		}
		if f, ok := body.(*os.File); ok {
			defer f.Close()
		}
	}
	// Do not follow a folder ID moved outside this mount by someone else.
	for _, a := range j.ancestors {
		f, err := p.api.meta(ctx, a.ID)
		if err != nil {
			return item{}, err
		}
		if len(a.Parents) != 1 || !pairLocation(f, a.ID, a.Name, a.Parents[0], true) {
			return item{}, syscall.ESTALE
		}
	}
	if j.base.ID == "" && j.reserved == "" {
		var ids struct{ IDs []string }
		if err := p.api.request(ctx, "GET", files+"/generateIds?count=1&space=drive", nil, nil, decode(&ids)); err != nil {
			return item{}, err
		}
		if len(ids.IDs) != 1 || ids.IDs[0] == "" {
			return item{}, syscall.EIO
		}
		j.reserved = ids.IDs[0]
	}
	id := cmp.Or(j.base.ID, j.reserved)
	// Reconcile a response lost to a timeout or crash. A name or a digest
	// alone is never proof of ownership; require our exact Drive ID as well.
	if j.sent != "" {
		f, err := p.api.meta(ctx, id)
		switch {
		case errors.Is(err, syscall.ENOENT) && j.base.ID == "":
			// Our reserved ID has not been created yet.
		case err != nil:
			return item{}, err
		case !pairLocation(f, id, j.name, j.parent, j.dir):
			return item{}, syscall.ESTALE
		case j.dir || (f.MD5Checksum == j.sent && f.MD5Checksum == sum && f.Size == j.size):
			return f, nil
		case f.MD5Checksum == j.sent:
			j.base = f
		case j.base.ID == "" || f.MD5Checksum != j.base.MD5Checksum:
			return item{}, syscall.ESTALE
		}
	}
	if j.base.ID != "" {
		m, err := p.api.list(ctx, j.parent, j.name)
		if err != nil {
			return item{}, err
		}
		if !pairLocation(m[j.name], id, j.name, j.parent, j.dir) || m[j.name].MD5Checksum != j.base.MD5Checksum {
			return item{}, syscall.ESTALE
		}
	}
	p.begin()
	if !p.current(j) {
		p.end()
		return item{}, syscall.EAGAIN
	}
	j.slot.Base, j.slot.Reserved, j.slot.Sent = j.base, j.reserved, sum
	var delta pairDelta
	delta.link(j.directory, j.name)
	err = p.commit(delta)
	p.end()
	if err != nil {
		return item{}, err
	}
	var out item
	if j.dir {
		if err := p.api.checkVacant(ctx, j.parent, j.name); err != nil {
			return item{}, err
		}
		b, _ := json.Marshal(map[string]any{"id": id, "name": j.name, "mimeType": folder, "parents": []string{j.parent}})
		err = p.api.request(ctx, "POST", files+"?fields="+fields, bytes.NewReader(b), map[string]string{"Content-Type": "application/json"}, decode(&out))
	} else {
		j.base.Name = j.name
		out, err = p.api.uploadReserved(ctx, j.base, j.parent, body, j.size, sum, j.size <= MiB, j.reserved)
	}
	if err == nil && !pairLocation(out, id, j.name, j.parent, j.dir) {
		err = syscall.ESTALE
	}
	return out, err
}
