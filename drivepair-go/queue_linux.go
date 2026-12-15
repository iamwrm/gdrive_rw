package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"time"
)

// The worktree holds the bytes. A job means "publish the latest stable
// revision of this path", not "keep every intermediate save".
type task struct {
	Remove    bool `json:",omitempty"`
	Local     stamp
	Due       time.Time
	Attempts  int    `json:",omitempty"`
	LastError string `json:",omitempty"`
}

type uploadQueue struct {
	p            *project
	jobs         map[string]task
	dirty        bool
	retryChanges time.Time
}

const quiet = time.Second

func (p *project) loadQueue() (*uploadQueue, error) {
	q := &uploadQueue{p: p, jobs: make(map[string]task)}
	data, err := os.ReadFile(filepath.Join(p.state, "queue.json"))
	if os.IsNotExist(err) {
		return q, nil
	}
	if err != nil {
		return nil, err
	}
	if err = json.Unmarshal(data, &q.jobs); err != nil {
		return nil, err
	}
	if q.jobs == nil {
		return nil, errors.New("invalid workspace queue")
	}
	return q, nil
}

// Both index and queue are replaced atomically. Persist the acknowledged
// index before removing jobs. A crash in between is repaired by reconcile.
func (p *project) checkpoint(name string, data any) error {
	b, err := json.Marshal(data)
	if err != nil {
		return err
	}
	path := filepath.Join(p.state, name)
	f, err := os.OpenFile(path+".tmp", os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0600)
	if err != nil {
		return err
	}
	if _, err = f.Write(b); err == nil {
		err = f.Sync()
	}
	if err = errors.Join(err, f.Close()); err != nil {
		return err
	}
	if err = os.Rename(path+".tmp", path); err != nil {
		return err
	}
	d, err := os.Open(p.state)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

func (q *uploadQueue) save() error {
	if !q.dirty {
		return nil
	}
	if err := q.p.checkpoint("queue.json", q.jobs); err != nil {
		return fmt.Errorf("%w: %w", errCheckpoint, err)
	}
	q.dirty = false
	return nil
}

func (q *uploadQueue) observe(path string, s stamp, exists bool) {
	job, queued := q.jobs[path]
	rec, known := q.p.index[path]
	if !exists && known && q.p.mirror() && path != "." {
		if !job.Remove {
			q.jobs[path] = task{Remove: true, Due: time.Now().Add(trashGrace)}
			q.dirty = true
		}
		return
	}
	if !exists || (known && rec.Local == s) {
		if queued {
			delete(q.jobs, path)
			q.dirty = true
		}
		return
	}
	if !queued || job.Remove || job.Local != s {
		q.jobs[path] = task{Local: s, Due: time.Now().Add(quiet)}
		q.dirty = true
	}
}

func (q *uploadQueue) reconcile(w *notifier) error {
	local, err := q.p.scanWatching(w)
	if err != nil {
		return err
	}
	if q.p.mirror() {
		for path := range q.p.index {
			if _, ok := local[path]; !ok && path != "." {
				q.observe(path, stamp{}, false)
			}
		}
	}
	for path := range q.jobs {
		if _, ok := local[path]; !ok {
			q.observe(path, stamp{}, false)
		}
	}
	for path, s := range local {
		q.observe(path, s, true)
	}
	return q.save()
}

func (q *uploadQueue) refresh(paths map[string]struct{}) error {
	if len(paths) == 0 {
		return nil
	}
	root, err := os.OpenRoot(q.p.dir)
	if err != nil {
		return err
	}
	defer root.Close()
	for path := range paths {
		fi, err := root.Lstat(path)
		switch {
		case os.IsNotExist(err):
			q.observe(path, stamp{}, false)
		case err != nil:
			return err
		case fi.IsDir():
			q.observe(path, stamp{}, true)
		case fi.Mode().IsRegular():
			q.observe(path, signature(fi), true)
		default:
			q.observe(path, stamp{}, false)
		}
	}
	return q.save()
}

func (q *uploadQueue) run(ctx context.Context, force bool) error {
	now := time.Now()
	if q.p.mirror() && len(q.jobs) > 0 {
		if !force && now.Before(q.retryChanges) {
			return nil
		}
		key, err := objectKey(q.p.dir)
		if err != nil || key != q.p.index["."].Key {
			return fmt.Errorf("%w: checkout root replaced", errCheckpoint)
		}
		if err := q.applyChanges(ctx, force); err != nil {
			q.retryChanges = time.Now().Add(15 * time.Second)
			return err
		}
	}
	var paths []string
	for path, t := range q.jobs {
		if !t.Remove && (force || !now.Before(t.Due)) {
			paths = append(paths, path)
		}
	}
	if len(paths) == 0 {
		return nil
	}
	sort.Slice(paths, func(i, j int) bool { return q.jobs[paths[i]].Due.Before(q.jobs[paths[j]].Due) })
	var failures []error
	for len(paths) > 0 {
		n := min(len(paths), 16)
		batch := make([]change, 0, n)
		for _, path := range paths[:n] {
			batch = append(batch, change{path: path, old: q.p.index[path].Remote, local: q.jobs[path].Local})
		}
		paths = paths[n:]
		synced := 0
		err := q.p.uploadBatch(ctx, batch, func(path string, err error) {
			q.dirty = true
			if err == nil {
				delete(q.jobs, path)
				synced++
				return
			}
			job := q.jobs[path]
			job.Attempts++
			job.LastError = err.Error()
			job.Due = time.Now().Add(min(time.Second<<min(job.Attempts, 6), time.Minute))
			q.jobs[path] = job
			failures = append(failures, fmt.Errorf("%q: %w", path, err))
		})
		if err != nil {
			return err
		}
		if err = q.save(); err != nil {
			return err
		}
		fmt.Printf("batch: %d synced, %d pending\n", synced, len(q.jobs))
		if !force {
			break
		} // drain pending kernel events before the next batch
	}
	return errors.Join(failures...)
}

func (p *project) push(ctx context.Context) error {
	q, err := p.loadQueue()
	if err != nil {
		return err
	}
	if err = q.reconcile(nil); err != nil {
		return err
	}
	if err = q.run(ctx, true); err != nil {
		return err
	}
	if len(q.jobs) > 0 {
		return fmt.Errorf("%d operations pending; check workspace status and retry after the grace period", len(q.jobs))
	}
	return nil
}
