package main

import (
	"container/list"
	"context"
	"errors"
	"math/rand/v2"
	"sync"
	"syscall"
	"time"
)

// The namespace and its operation enter the WAL together. A zero parent
// means trash. Parent inode numbers let a move target an offline mkdir
// whose Drive ID has not been assigned yet.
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

// The WAL owns Changes. Rebuild these two indexes in sequence order on
// open so selecting four jobs never has to regroup the entire backlog.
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

// Only the oldest operation for each ID is eligible. Moves and directory
// removals stay serial; unrelated ordinary files can go to Trash together.
type changeJob struct {
	change *pairChange
	parent string
	ack    item
	err    error
}

func (p *pairStore) changeBatch(now time.Time) []changeJob {
	jobs := make([]changeJob, 0, min(len(p.Changes), p.trashWidth))
	for link := p.order.Front(); link != nil; link = link.Next() {
		c := link.Value.(*pairChange)
		if p.byID[c.Base.ID][0] != c || now.Before(c.Due) {
			continue
		}
		serial := c.Parent != 0 || c.Base.dir()
		if serial && len(jobs) != 0 {
			continue
		}
		j := changeJob{change: c}
		if c.Parent != 0 {
			j.parent = p.folderID(p.Nodes[c.Parent])
			if j.parent == "" {
				continue
			}
		}
		jobs = append(jobs, j)
		if serial || len(jobs) == p.trashWidth {
			break
		}
	}
	return jobs
}

func pairParallel(n int, run func(int)) {
	var wg sync.WaitGroup
	wg.Add(n)
	for i := range n {
		go func() {
			defer wg.Done()
			run(i)
		}()
	}
	wg.Wait()
}

func (p *pairStore) sendChanges(ctx context.Context, jobs []changeJob) {
	pairParallel(len(jobs), func(i int) {
		j := &jobs[i]
		j.ack, j.err = p.api.syncChange(ctx, j.change, j.parent)
	})
	defer p.begin().end()
	if p.failure != nil {
		return
	}
	// The IDs are independent. Keep their individual replay records
	// but use one status lock and one durability barrier per batch.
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

// Don't upload beneath a directory that has not moved yet.
func (p *pairStore) changing(e *pairEntry) bool {
	for ; e.Ino != 1; e = p.Nodes[e.Parent] {
		if len(p.byID[p.slot(e).Base.ID]) != 0 {
			return true
		}
	}
	return false
}

// The durable ID, rather than a second name search, identifies the
// source. A successful remote PATCH may have lost its reply. Reconcile
// that exact ID before retrying; never issue a permanent DELETE.
func (d *drive) syncChange(ctx context.Context, c *pairChange, parent string) (item, error) {
	old := c.Base
	f, headers, err := d.readForPatch(ctx, old.ID)
	if err != nil {
		return item{}, err
	}
	trash := c.Parent == 0
	if f.ID != old.ID || f.dir() != old.dir() {
		return item{}, syscall.ESTALE
	}
	if trash && f.Trashed {
		return f, nil
	}
	if !f.dir() && (old.MD5Checksum == "" || f.MD5Checksum != old.MD5Checksum || f.Size != old.Size) {
		return item{}, syscall.ESTALE
	}
	if !trash && f.at(parent, c.Name) {
		return f, nil
	}
	if !f.at(old.Parents[0], old.Name) {
		return item{}, syscall.ESTALE
	}
	if !trash {
		err = d.checkVacant(ctx, parent, c.Name)
	} else if f.dir() {
		err = d.checkVacant(ctx, f.ID, "")
	}
	if err != nil {
		return item{}, err
	}
	out, err := d.patchEntry(ctx, f, parent, c.Name, headers)
	if err != nil {
		return item{}, err
	}
	if out.ID != old.ID || out.Trashed != trash || (!trash && (!out.at(parent, c.Name) || out.dir() != old.dir() || out.MD5Checksum != old.MD5Checksum)) {
		return item{}, syscall.EIO
	}
	return out, nil
}

// Called by the single publisher with both locks held. Carry the verified
// baseline into the next move, or into the current slot (possibly replaced
// by a local atomic save). Replay never has to infer a move from a path.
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
		// A quota response or outage is not specific to one inode.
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
