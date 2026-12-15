package main

import (
	"bufio"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"
)

const historyName = "history.jsonl"
const historyLimit = 4 << 20

type syncEvent struct {
	At                      time.Time
	Direction, Action, Path string
	To                      string `json:",omitempty"`
	Bytes                   int64
	Result                  string
}

// Capture names before releasing the namespace lock, especially for queued moves.
func (p *pairStore) relative(d *pairEntry, name string) string {
	parts := []string{name}
	for ; d != nil && d.Ino != 1; d = p.Nodes[d.Parent] {
		parts = append(parts, d.Name)
	}
	slices.Reverse(parts)
	return strings.Join(parts, "/")
}

func (p *pairStore) event(direction, action, path, to string, size int64, err error) {
	if p.RootID == "" || p.state == "" {
		return
	}
	result := "OK"
	switch {
	case errors.Is(err, syscall.ESTALE), errors.Is(err, syscall.EEXIST), errors.Is(err, syscall.ENOTEMPTY):
		result = "CONFLICT"
	case errors.Is(err, syscall.EBUSY):
		result = "BUSY"
	case errors.Is(err, syscall.EAGAIN):
		result = "RETRY"
	case err != nil:
		result = "FAILED"
	}
	// Never persist raw errors: HTTP diagnostics may contain credentials.
	p.historyMu.Lock()
	defer p.historyMu.Unlock()
	e := syncEvent{time.Now().UTC(), direction, action, path, to, size, result}
	if err := appendEvent(filepath.Join(p.state, historyName), e); err != nil {
		fmt.Fprintln(os.Stderr, "history:", err)
	}
}

// Diagnostic only: a history failure must not affect the write-back journal.
func appendEvent(path string, e syncEvent) error {
	b, err := json.Marshal(e)
	if err != nil {
		return err
	}
	if st, err := os.Stat(path); err == nil && st.Size()+int64(len(b)+1) > historyLimit {
		if err = os.Rename(path, path+".1"); err != nil {
			return err
		}
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	_, err = f.Write(append(b, '\n'))
	return errors.Join(err, f.Close())
}

func (e syncEvent) String() string {
	size := "-"
	if e.Bytes >= 0 {
		size = strconv.FormatInt(e.Bytes, 10) + " B"
	}
	path := strconv.Quote(e.Path)
	if e.To != "" {
		path += " -> " + strconv.Quote(e.To)
	}
	return fmt.Sprintf("%s  %-4s %-8s %-8s %10s  %s", e.At.Local().Format("2006-01-02 15:04:05"), e.Direction, e.Action, e.Result, size, path)
}

type historyCursor struct {
	info   os.FileInfo
	offset int64
}

// Track the inode, not its name: a follower can finish the old generation
// after rotation. Keep partial lines for the next read.
func (c *historyCursor) read(path string, accept func(syncEvent)) error {
	f, err := os.Open(path)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return err
	}
	if c.info == nil || !os.SameFile(c.info, info) || info.Size() < c.offset {
		c.offset = 0
	}
	c.info = info
	if _, err = f.Seek(c.offset, io.SeekStart); err != nil {
		return err
	}
	r := bufio.NewReader(f)
	for {
		b, err := r.ReadBytes('\n')
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
		c.offset += int64(len(b))
		var e syncEvent
		if json.Unmarshal(b, &e) == nil && !e.At.IsZero() {
			accept(e)
		}
	}
}

func runHistory(args []string) error {
	flags := flag.NewFlagSet("history", flag.ContinueOnError)
	n := flags.Int("n", 50, "last N matching events")
	push := flags.Bool("push", false, "uploads and outgoing changes")
	pull := flags.Bool("pull", false, "downloads and incoming changes")
	failed := flags.Bool("failed", false, "only unsuccessful attempts")
	since := flags.Duration("since", 0, "look back a duration, e.g. 24h")
	follow := flags.Bool("f", false, "follow new events")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 || *n < 0 || *since < 0 || (*push && *pull) {
		return errors.New("usage: drivepair history [-n N] [--push | --pull] [--failed] [--since 24h] [-f]")
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return err
	}
	path := filepath.Join(home, ".drivepair", "fs-auto-v1", historyName)
	var cursor historyCursor
	var initial []syncEvent
	live := false
	cutoff := time.Now().Add(-*since)
	accept := func(e syncEvent) {
		if *push && e.Direction != "PUSH" || *pull && e.Direction != "PULL" || *failed && e.Result == "OK" || *since > 0 && e.At.Before(cutoff) {
			return
		}
		if live {
			fmt.Println(e)
		} else {
			initial = append(initial, e)
		}
	}
	if err := cursor.read(path+".1", accept); err != nil {
		return err
	}
	for {
		if err := cursor.read(path, accept); err != nil {
			return err
		}
		if !live {
			for _, e := range initial[max(0, len(initial)-*n):] {
				fmt.Println(e)
			}
			initial = nil
			live = true
		}
		if !*follow {
			return nil
		}
		time.Sleep(500 * time.Millisecond)
		if info, err := os.Stat(path + ".1"); err == nil && cursor.info != nil && os.SameFile(info, cursor.info) {
			if err := cursor.read(path+".1", accept); err != nil {
				return err
			}
		}
	}
}
