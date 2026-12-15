package main

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"
)

// Model an idle watcher with a fully acknowledged checkout. No Google I/O.
func BenchmarkCleanScan(b *testing.B) {
	for _, n := range []int{1000, 10000, 50000} {
		b.Run(fmt.Sprintf("files_%d", n), func(b *testing.B) {
			b.StopTimer()
			p := &project{dir: b.TempDir(), index: make(map[string]record)}
			for i := range n {
				dir := filepath.Join(p.dir, fmt.Sprintf("src%d", i/100))
				if i%100 == 0 {
					if err := os.Mkdir(dir, 0700); err != nil {
						b.Fatal(err)
					}
				}
				if err := os.WriteFile(filepath.Join(dir, fmt.Sprintf("unit%d.py", i)), nil, 0600); err != nil {
					b.Fatal(err)
				}
			}
			prev, err := p.scan()
			if err != nil {
				b.Fatal(err)
			}
			for name, s := range prev {
				p.index[name] = record{Local: s}
			}
			q := &uploadQueue{p: p, jobs: make(map[string]task)}
			b.ReportAllocs()
			b.ResetTimer()
			b.StartTimer()
			for range b.N {
				if err := q.reconcile(nil); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
