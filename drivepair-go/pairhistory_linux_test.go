package main

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestHistoryRotation(t *testing.T) {
	p := &pairStore{state: t.TempDir(), pairIndex: pairIndex{RootID: "root"}}
	name := filepath.Join(p.state, historyName)
	p.event("PULL", "DOWNLOAD", "folder/line\n\x1b[31m", "", 8, errors.New("never expose this error"))
	b, err := os.ReadFile(name)
	if err != nil || strings.Contains(string(b), "never expose") {
		t.Fatal("raw error or missing log", err)
	}
	st, err := os.Stat(name)
	if err != nil || st.Mode().Perm() != 0600 {
		t.Fatal("unsafe log permissions")
	}
	var cursor historyCursor
	var events []syncEvent
	read := func(path string) {
		if err := cursor.read(path, func(e syncEvent) { events = append(events, e) }); err != nil {
			t.Fatal(err)
		}
	}
	read(name)
	read(name)
	if len(events) != 1 || events[0].Result != "FAILED" || strings.ContainsAny(events[0].String(), "\n\x1b") {
		t.Fatal(events)
	}
	// Force rollover after another event has appeared but before the next poll.
	p.event("PUSH", "CREATE", "second", "", 5, nil)
	if err := os.Truncate(name, historyLimit); err != nil {
		t.Fatal(err)
	}
	p.event("PUSH", "UPDATE", "third", "", 4, nil)
	read(name + ".1")
	read(name)
	if len(events) != 3 || events[1].Path != "second" || events[2].Path != "third" {
		t.Fatal(events)
	}
}

func TestHistoryPartialLine(t *testing.T) {
	f, err := os.CreateTemp(t.TempDir(), "history")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	var c historyCursor
	count := 0
	add := func(s string) {
		if _, err := f.WriteString(s); err != nil {
			t.Fatal(err)
		}
		if err := c.read(f.Name(), func(e syncEvent) { count++ }); err != nil {
			t.Fatal(err)
		}
	}
	add("bad line\n{\"At\":\"" + time.Now().Format(time.RFC3339))
	if count != 0 {
		t.Fatal(count)
	}
	add("\"}\n")
	if count != 1 {
		t.Fatal(count)
	}
}
