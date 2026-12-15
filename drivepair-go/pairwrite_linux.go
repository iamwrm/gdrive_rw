package main

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"slices"
	"sync"
	"syscall"
	"time"
)

type pairJob struct {
	e              *pairEntry
	slot           *pairSlot
	directory      *pairEntry
	generation     uint64
	name, parent   string
	path           string
	dir            bool
	ancestors      []item
	base           item
	reserved, sent string
	size           int64
	src            *os.File
	inline         []byte
	body           io.Reader
	sum            string
	ack            item
	err            error
}

func (p *pairStore) nextJob(now time.Time, batch ...*pairJob) *pairJob {
	var best *pairEntry
pending:
	for _, e := range p.dirty {
		if !e.Dirty || e.Private || now.Before(e.Due) || (best != nil && !e.Due.Before(best.Due)) {
			continue
		}
		if p.folderID(p.Nodes[e.Parent]) == "" || (len(p.byID) != 0 && p.changing(e)) {
			continue
		}
		for _, j := range batch {
			if j.e == e || j.base.ID != "" && j.base.ID == p.slot(e).Base.ID {
				continue pending
			}
		}
		best = e
	}
	if best == nil {
		return nil
	}
	s := p.slot(best)
	d := p.Nodes[best.Parent]
	j := &pairJob{e: best, generation: best.generation, slot: s, directory: d, name: best.Name, dir: best.dir(),
		parent: p.folderID(d), base: s.Base, reserved: s.Reserved, sent: s.Sent, size: best.size, inline: best.Inline}
	j.path = p.relative(d, j.name)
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
		err := p.barrier(true)
		p.end()
		if err != nil {
			return false
		}
		p.sendChanges(ctx, jobs)
		return true
	}
	var batch []*pairJob
	for len(batch) < 4 {
		j := p.nextJob(now, batch...)
		if j == nil {
			break
		}
		batch = append(batch, j)
		if p.RootID == "" || j.src != nil {
			break
		}
	}
	p.end()
	if len(batch) == 0 {
		return false
	}
	p.prepareJobs(ctx, batch)
	if len(batch) == 1 {
		p.sendJob(ctx, batch[0])
	} else {
		parallel(len(batch), func(i int) { p.sendJob(ctx, batch[i]) })
	}
	return true
}

func (p *pairStore) sendJob(ctx context.Context, j *pairJob) {
	if j.src != nil {
		defer j.src.Close()
	}
	if f, ok := j.body.(*os.File); ok {
		defer f.Close()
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
		p.event("PUSH", action, j.path, "", size, err)
	}
	defer p.begin().end()
	if err != nil {
		if p.current(j) && ctx.Err() == nil {
			p.retry(j.e, err)
		}
		return
	}
	if p.failure != nil || p.Nodes[j.directory.Ino] != j.directory || j.directory.Children[j.name] != j.slot {
		return
	}
	j.slot.Base, j.slot.Reserved, j.slot.Sent = ack, "", ""
	var delta pairDelta
	delta.link(j.directory, j.name)
	if p.current(j) {
		j.e.Dirty, j.e.Attempts, j.e.LastError = false, 0, ""
		delta.node(j.e)
	}
	p.commit(delta)
}

func (p *pairStore) worker(ctx context.Context) {
	ticker := time.NewTicker(200 * time.Millisecond)
	defer ticker.Stop()
	busy := false
	for {
		if !busy {
			select {
			case <-ctx.Done():
			case <-ticker.C:
			case <-p.changesReady:
				time.Sleep(12 * time.Millisecond)
			}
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
		busy = p.RootID != ""
		for range 16 {
			if ctx.Err() != nil || !p.publishOne(ctx) {
				busy = false
				break
			}
		}
	}
}

func (p *pairStore) snapshot(j *pairJob) (io.Reader, string, error) {
	if j.src != nil {
		if err := j.src.Sync(); err != nil {
			return nil, "", err
		}
	}
	if j.size > MiB {
		if err := reserve(p.state, j.size); err != nil {
			return nil, "", err
		}
	}
	return snapshot(p.state, j.src, j.size, j.inline)
}

func pairLocation(f item, id, name, parent string, dir bool) bool {
	return f.ID == id && f.dir() == dir && f.at(parent, name)
}

func (d *drive) reserveJobs(ctx context.Context, jobs []*pairJob) error {
	if len(jobs) == 0 {
		return nil
	}
	var ids struct{ IDs []string }
	path := fmt.Sprintf("%s/generateIds?count=%d&space=drive", files, len(jobs))
	if err := d.request(ctx, "GET", path, nil, nil, decode(&ids)); err != nil {
		return err
	}
	if len(ids.IDs) != len(jobs) {
		return syscall.EIO
	}
	for i, id := range ids.IDs {
		if id == "" || slices.Contains(ids.IDs[:i], id) {
			return syscall.EIO
		}
	}
	for i, j := range jobs {
		j.reserved = ids.IDs[i]
	}
	return nil
}

func (d *drive) checkJobs(ctx context.Context, jobs []*pairJob) {
	if len(jobs) == 0 {
		return
	}
	targets := make([]driveTarget, len(jobs))
	for i, j := range jobs {
		targets[i] = driveTarget{j.parent, j.name}
	}
	m, err := d.listTargets(ctx, targets)
	for i, j := range jobs {
		f, found := m[targets[i]]
		j.checkMatch(f, found, err)
	}
}

func (j *pairJob) checkMatch(f item, found bool, err error) {
	switch {
	case err != nil:
		j.err = err
	case j.base.ID != "":
		if !pairLocation(f, j.base.ID, j.name, j.parent, j.dir) || f.MD5Checksum != j.base.MD5Checksum {
			j.err = syscall.ESTALE
		}
	case found:
		j.err = syscall.EEXIST
	}
}

func (p *pairStore) prepareJobs(ctx context.Context, batch []*pairJob) {
	parents := make(map[string]func() (item, error))
	var creates, updates []*pairJob
	for _, j := range batch {
		j.sum = "mkdir"
		if !j.dir {
			j.body, j.sum, j.err = p.snapshot(j)
			if j.err != nil {
				j.ancestors = nil
				continue
			}
		}
		for _, a := range j.ancestors {
			if parents[a.ID] == nil {
				parents[a.ID] = sync.OnceValues(func() (item, error) { return p.api.meta(ctx, a.ID) })
			}
		}
		if j.base.ID == "" && j.reserved == "" {
			creates = append(creates, j)
		} else if j.base.ID != "" && j.sent == "" {
			updates = append(updates, j)
		}
	}
	ancestorErrors := make([]error, len(batch))
	check := func(i int) {
		j := batch[i]
		for _, a := range j.ancestors {
			f, err := parents[a.ID]()
			if err == nil && (len(a.Parents) != 1 || !pairLocation(f, a.ID, a.Name, a.Parents[0], true)) {
				err = syscall.ESTALE
			}
			if err != nil {
				ancestorErrors[i] = err
				return
			}
		}
	}
	preflight := func() {
		if err := p.api.reserveJobs(ctx, creates); err != nil {
			for _, j := range creates {
				j.err = err
			}
		}
		p.api.checkJobs(ctx, updates)
	}
	if p.RootID == "" {
		check(0)
		if ancestorErrors[0] == nil {
			preflight()
		}
	} else {
		parallel(len(batch)+1, func(i int) {
			if i == len(batch) {
				preflight()
			} else {
				check(i)
			}
		})
	}
	var pending []*pairJob
	for i, j := range batch {
		if err := ancestorErrors[i]; err != nil {
			a, ok := err.(*rateLimit)
			b, limited := j.err.(*rateLimit)
			if !ok || !limited || a.until.After(b.until) {
				j.err = errors.Join(err, j.err)
			}
		}
		if j.err != nil || j.sent == "" {
			continue
		}
		j.ack, j.err = p.recoverUpload(ctx, j)
		if j.err == nil && j.ack.ID == "" && j.base.ID != "" {
			pending = append(pending, j)
		}
	}
	p.api.checkJobs(ctx, pending)
	reserved := p.recordUploads(batch)
	p.api.checkJobs(ctx, reserved)
}

func (p *pairStore) recoverUpload(ctx context.Context, j *pairJob) (item, error) {
	id := cmp.Or(j.base.ID, j.reserved)
	f, err := p.api.meta(ctx, id)
	switch {
	case errors.Is(err, syscall.ENOENT) && j.base.ID == "":
	case err != nil:
		return item{}, err
	case !pairLocation(f, id, j.name, j.parent, j.dir):
		return item{}, syscall.ESTALE
	case j.dir || (f.MD5Checksum == j.sent && f.MD5Checksum == j.sum && f.Size == j.size):
		return f, nil
	case f.MD5Checksum == j.sent:
		j.base = f
	case j.base.ID == "" || f.MD5Checksum != j.base.MD5Checksum:
		return item{}, syscall.ESTALE
	}
	return item{}, nil
}

func (p *pairStore) recordUploads(batch []*pairJob) []*pairJob {
	defer p.begin().end()
	var delta pairDelta
	var creates []*pairJob
	for _, j := range batch {
		if j.err != nil || j.ack.ID != "" {
			continue
		}
		if !p.current(j) {
			j.err = syscall.EAGAIN
			continue
		}
		j.slot.Base, j.slot.Reserved, j.slot.Sent = j.base, j.reserved, j.sum
		delta.link(j.directory, j.name)
		if j.base.ID == "" {
			creates = append(creates, j)
		}
	}
	if len(delta.Links) == 0 {
		return nil
	}
	if err := p.commit(delta); err != nil {
		for _, j := range batch {
			j.err = err
		}
		return nil
	}
	return creates
}

func (p *pairStore) publish(ctx context.Context, j *pairJob) (item, error) {
	if j.err != nil || j.ack.ID != "" {
		return j.ack, j.err
	}
	id := cmp.Or(j.base.ID, j.reserved)
	var out item
	var err error
	if j.dir {
		if j.base.ID != "" {
			if err := p.api.checkVacant(ctx, j.parent, j.name); err != nil {
				return item{}, err
			}
		}
		out, err = p.api.mkdir(ctx, j.parent, j.name, id)
	} else {
		j.base.Name = j.name
		out, err = p.api.uploadReserved(ctx, j.base, j.parent, j.body, j.size, j.sum, j.size <= MiB, j.reserved)
	}
	if err == nil && !pairLocation(out, id, j.name, j.parent, j.dir) {
		err = syscall.ESTALE
	}
	return out, err
}
