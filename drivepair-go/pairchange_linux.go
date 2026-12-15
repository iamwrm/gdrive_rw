package main

import (
	"container/list"
	"context"
	"errors"
	"math/rand/v2"
	"slices"
	"syscall"
	"time"
)

type pairChange struct {
	Seq, Parent    uint64
	Name           string
	Base           item
	Attempts       int
	Due            time.Time
	LastError      string
	Source, Target string `json:",omitempty"`
	link           *list.Element
}

func (p *pairStore) track(c *pairChange) {
	if p.byID == nil {
		p.byID = make(map[string][]*pairChange)
	}
	c.link = p.order.PushBack(c)
	p.byID[c.Base.ID] = append(p.byID[c.Base.ID], c)
}

func (idx *pairIndex) enqueue(c *pairChange) {
	if idx.Changes == nil {
		idx.Changes = make(map[uint64]*pairChange)
	}
	idx.Changes[c.Seq] = c
}

func (p *pairStore) schedule(d *pairDelta, base item, parent uint64, name string) {
	c := &pairChange{Seq: p.Next, Base: base, Parent: parent, Name: name}
	p.Next++
	p.enqueue(c)
	p.track(c)
	d.Change = c
	select {
	case p.changesReady <- struct{}{}:
	default:
	}
}

type changeJob struct {
	change  *pairChange
	parent  string
	headers map[string]string
	ack     item
	err     error
}

func (j changeJob) overlaps(other changeJob) bool {
	c, o := j.change, other.change
	return c.Base.at(other.parent, o.Name) || o.Base.at(j.parent, c.Name) ||
		j.parent == other.parent && c.Name == o.Name
}

func (p *pairStore) changeBatch(now time.Time) []changeJob {
	jobs := make([]changeJob, 0, min(len(p.Changes), p.changeWidth))
	for link := p.order.Front(); link != nil; link = link.Next() {
		c := link.Value.(*pairChange)
		j := changeJob{change: c}
		if c.Parent != 0 {
			j.parent = p.folderID(p.Nodes[c.Parent])
		}
		if p.byID[c.Base.ID][0] != c || now.Before(c.Due) || (c.Parent != 0 && j.parent == "") {
			if len(jobs) != 0 && c.Parent != 0 {
				break
			}
			continue
		}
		if len(jobs) != 0 {
			first := jobs[0].change
			switch {
			case (c.Parent == 0) != (first.Parent == 0):
				return jobs
			case c.Parent != 0:
				if c.Base.dir() || first.Base.dir() || slices.ContainsFunc(jobs, j.overlaps) {
					return jobs
				}
			case first.Base.dir():
				if !c.Base.dir() || first.Base.Parents[0] != c.Base.Parents[0] {
					return jobs
				}
			case c.Base.dir():
				continue
			}
		}
		jobs = append(jobs, j)
		if len(jobs) == p.changeWidth {
			break
		}
	}
	return jobs
}

func (p *pairStore) sendChanges(ctx context.Context, jobs []changeJob) {
	p.api.syncChanges(ctx, jobs)
	defer p.begin().end()
	if p.failure != nil {
		return
	}
	var ds []pairDelta
	for _, j := range jobs {
		if j.err == nil || ctx.Err() == nil {
			c := j.change
			action := "TRASH"
			if c.Parent != 0 {
				action = "RENAME"
				if len(c.Base.Parents) == 1 && c.Base.Parents[0] != j.parent {
					action = "MOVE"
				}
			}
			source, target := c.Source, c.Target
			if source == "" {
				source, target = c.Base.Name, c.Name
			}
			p.event("PUSH", action, source, target, -1, j.err)
			ds = append(ds, p.finishChange(c, j.ack, j.err))
		}
	}
	p.commit(ds...)
}

func (p *pairStore) changing(e *pairEntry) bool {
	for ; e.Ino != 1; e = p.Nodes[e.Parent] {
		if len(p.byID[p.slot(e).Base.ID]) != 0 {
			return true
		}
	}
	return false
}

func (j *changeJob) target() driveTarget {
	if j.change.Parent == 0 {
		return driveTarget{parent: j.change.Base.ID}
	}
	return driveTarget{j.parent, j.change.Name}
}

func (d *drive) syncChanges(ctx context.Context, jobs []changeJob) {
	parallel(len(jobs), func(i int) {
		j := &jobs[i]
		j.err = j.prepare(ctx, d)
		if j.headers != nil && j.change.Parent == 0 && !j.change.Base.dir() {
			j.ack, j.err = j.patch(ctx, d)
			j.headers = nil
		}
	})
	var targets []driveTarget
	for i := range jobs {
		if jobs[i].headers != nil {
			targets = append(targets, jobs[i].target())
		}
	}
	if len(targets) == 0 {
		return
	}
	matches, err := d.listTargets(ctx, targets)
	parallel(len(jobs), func(i int) {
		j := &jobs[i]
		if j.headers == nil {
			return
		}
		if err != nil {
			j.err = err
		} else if _, found := matches[j.target()]; found {
			j.err = syscall.EEXIST
			if j.change.Parent == 0 {
				j.err = syscall.ENOTEMPTY
			}
		} else {
			j.ack, j.err = j.patch(ctx, d)
		}
	})
}

func (j *changeJob) prepare(ctx context.Context, d *drive) error {
	c := j.change
	old := c.Base
	f, headers, err := d.readForPatch(ctx, old.ID)
	if err != nil {
		return err
	}
	trash := c.Parent == 0
	if f.ID != old.ID || f.dir() != old.dir() {
		return syscall.ESTALE
	}
	if trash && f.Trashed {
		j.ack = f
		return nil
	}
	if !f.dir() && (old.MD5Checksum == "" || f.MD5Checksum != old.MD5Checksum || f.Size != old.Size) {
		return syscall.ESTALE
	}
	if !trash && f.at(j.parent, c.Name) {
		j.ack = f
		return nil
	}
	if !f.at(old.Parents[0], old.Name) {
		return syscall.ESTALE
	}
	j.headers = headers
	return nil
}

func (j *changeJob) patch(ctx context.Context, d *drive) (item, error) {
	c, parent := j.change, j.parent
	old, trash := c.Base, c.Parent == 0
	out, err := d.patchEntry(ctx, old, parent, c.Name, j.headers)
	if err != nil {
		return item{}, err
	}
	if out.ID != old.ID || out.Trashed != trash || (!trash && (!out.at(parent, c.Name) || out.dir() != old.dir() || out.MD5Checksum != old.MD5Checksum)) {
		return item{}, syscall.EIO
	}
	return out, nil
}

func (p *pairStore) finishChange(c *pairChange, ack item, err error) pairDelta {
	if err != nil {
		c.Attempts++
		c.LastError = err.Error()
		c.Due = p.retryAt(err, c.Attempts)
		return pairDelta{Change: c}
	}
	delta := pairDelta{Done: c.Seq}
	delete(p.Changes, c.Seq)
	p.order.Remove(c.link)
	chain := p.byID[ack.ID]
	chain[0] = nil
	if rest := chain[1:]; len(rest) > 0 {
		p.byID[ack.ID] = rest
		rest[0].Base = ack
		delta.Change = rest[0]
	} else {
		delete(p.byID, ack.ID)
		if c.Parent != 0 {
			d := p.Nodes[c.Parent]
			s := d.Children[c.Name]
			if s == nil || s.Base.ID != ack.ID {
				p.fail(errPairJournal)
				return pairDelta{}
			}
			s.Base = ack
			delta.link(d, c.Name)
		}
	}
	return delta
}

func (p *pairStore) retryAt(err error, attempt int) time.Time {
	delay := min(time.Second<<min(attempt, 6), time.Minute)
	if errors.Is(err, syscall.ESTALE) || errors.Is(err, syscall.EEXIST) {
		delay = time.Minute
	}
	due := time.Now().Add(delay)
	if p.RootID != "" && (errors.Is(err, syscall.EAGAIN) || errors.Is(err, syscall.EIO)) {
		var limited *rateLimit
		if errors.As(err, &limited) && limited.until.After(due) {
			due = limited.until
		}
		due = due.Add(rand.N(time.Second))
		if due.After(p.resume) {
			p.resume = due
		}
	}
	return due
}
