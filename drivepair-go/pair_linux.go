package main

import (
	"container/list"
	"context"
	"crypto/sha256"
	"errors"
	"flag"
	"fmt"
	"maps"
	"os"
	"os/signal"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/hanwen/go-fuse/v2/fs"
	"github.com/hanwen/go-fuse/v2/fuse"
)

// The namespace, acknowledged Drive versions and work queue commit together.
// An inode follows open handles across rename; a slot stays at its path. In
// particular, save.tmp -> document must PATCH document, not save.tmp.
type pairSlot struct {
	Ino      uint64
	Base     item
	Reserved string `json:",omitempty"` // pre-generated ID, durable before POST
	Sent     string `json:",omitempty"` // digest of an upload with uncertain outcome
	Blocked  bool   `json:",omitempty"`
}

type pairEntry struct {
	Ino, Parent uint64
	Name        string
	Mode        uint32
	Modified    time.Time
	Listed      bool
	Pinned      bool                 `json:",omitempty"`
	Children    map[string]*pairSlot `json:",omitempty"`
	Cached      bool
	Inline      []byte // nil = external or uncached; empty must round-trip
	Private     bool   // ignored paths and descendants never upload
	Dirty       bool
	Due         time.Time
	Attempts    int    `json:",omitempty"`
	LastError   string `json:",omitempty"`

	generation uint64
	loading    chan struct{}
	opened     int
	file       *os.File
	access     time.Time
	size       int64
}

func (e *pairEntry) dir() bool { return e.Mode&syscall.S_IFMT == syscall.S_IFDIR }

type pairIndex struct {
	Folder  string
	RootID  string                 `json:",omitempty"` // canonical ID, not the API alias "root"
	Changes map[uint64]*pairChange `json:",omitempty"`
	Next    uint64
	Nodes   map[uint64]*pairEntry
}

type pairStore struct {
	// Take writer before mu. Keep writer through intent + mutation,
	// not the final reply barrier. Hot reads need only mu. Neither
	// lock spans a network request.
	writer, mu sync.Mutex
	historyMu  sync.Mutex
	pairIndex
	order        list.List
	byID         map[string][]*pairChange
	api          *drive
	state        string
	lock, dir    *os.File
	log          *pairJournal
	inline       int
	budget       int64
	trashWidth   int
	changesReady chan struct{}
	delay        time.Duration
	buffered     bool
	failure      error
	resume       time.Time // publisher-wide cooldown on quota and network errors
}

func (p *pairStore) begin() *pairStore {
	p.writer.Lock()
	p.mu.Lock()
	return p
}

func (p *pairStore) end() {
	p.mu.Unlock()
	p.writer.Unlock()
}

// A miss can populate the cache, so take both locks and recheck in
// list/ensure. A hit can proceed even while another inode is syncing.
func (p *pairStore) lockRead(e *pairEntry, trunc bool) func() {
	p.mu.Lock()
	if !trunc && e.loading == nil && (e.Listed || e.Cached) {
		return p.mu.Unlock
	}
	p.mu.Unlock()
	return p.begin().end
}

func (p *pairStore) blob(ino uint64) string {
	return filepath.Join(p.state, "data", strconv.FormatUint(ino, 10))
}

func (p *pairStore) slot(e *pairEntry) *pairSlot {
	return p.Nodes[e.Parent].Children[e.Name]
}

func (p *pairStore) folderID(d *pairEntry) string {
	if d.Ino == 1 {
		if p.RootID != "" {
			return p.RootID
		}
		return p.Folder
	}
	return p.slot(d).Base.ID
}

func pairSync(path string) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	return f.Sync()
}

func (p *pairStore) localOnly(name string) bool {
	if p.RootID != "" {
		return ignored(name) || strings.HasSuffix(name, ".swp")
	}
	return pairSkip(name)
}

// Optional local-only exclusion for the exclusive subfolder prototype.
var pairExcludedName string

func pairSkip(name string) bool {
	return ignored(name) || (pairExcludedName != "" && name == pairExcludedName)
}

func (p *pairStore) insert(d *pairEntry, name string, mode uint32) *pairEntry {
	e := &pairEntry{Ino: p.Next, Mode: mode, Modified: time.Now()}
	p.Next++
	p.attach(d, name, e)
	return e
}

func (d *pairEntry) setSlot(name string, s *pairSlot) {
	if d.Children == nil {
		d.Children = make(map[string]*pairSlot)
	}
	d.Children[name] = s
}

// The entry moves with the file. The slot and its Drive identity stay put.
func (p *pairStore) attach(d *pairEntry, name string, e *pairEntry) {
	e.Parent, e.Name, e.Private = d.Ino, name, d.Private || p.localOnly(name)
	p.Nodes[e.Ino] = e
	if d.Children[name] == nil {
		d.setSlot(name, &pairSlot{})
	}
	d.Children[name].Ino = e.Ino
	if p.RootID != "" && d.Children[name].Base.ID != "" {
		e.Private = false
	}
}

func (p *pairStore) validate() error {
	bad := errors.New("invalid fs index or missing cached data; preserve state for recovery")
	if strings.HasPrefix(p.Folder, "root:") != (p.RootID != "") || (p.RootID == "" && len(p.Changes) != 0) {
		return bad
	}
	for _, seq := range slices.Sorted(maps.Keys(p.Changes)) {
		c := p.Changes[seq]
		if c == nil || seq != c.Seq || seq == 0 || seq >= p.Next || c.Base.ID == "" || c.Base.ID == p.RootID ||
			len(c.Base.Parents) != 1 || !c.Base.visible() || c.Base.Trashed || (c.Parent == 0) != (c.Name == "") {
			return bad
		}
		if c.Parent != 0 && (p.Nodes[c.Parent] == nil || !p.Nodes[c.Parent].dir()) {
			return bad
		}
		p.track(c)
	}
	if root := p.Nodes[1]; root == nil || !root.dir() || root.Parent != 0 {
		return bad
	}
	for ino, e := range p.Nodes {
		if e == nil || e.Ino != ino || ino == 0 || ino >= p.Next || (e.Dirty && (ino == 1 || e.Private)) {
			return bad
		}
		if ino != 1 {
			d := p.Nodes[e.Parent]
			if d == nil || !d.dir() || d.Children[e.Name] == nil || d.Children[e.Name].Ino != ino ||
				e.Private != (d.Private || (p.localOnly(e.Name) && d.Children[e.Name].Base.ID == "")) {
				return bad
			}
		}
		for name, s := range e.Children {
			if s == nil {
				return bad
			}
			if s.Ino != 0 {
				child := p.Nodes[s.Ino]
				if child == nil || child.Parent != ino || child.Name != name || s.Blocked {
					return bad
				}
			}
		}
		switch {
		case e.dir():
			if e.Cached || e.Inline != nil {
				return bad
			}
		case e.Listed || len(e.Children) != 0:
			return bad
		case !e.Cached:
			if e.Inline != nil || e.Dirty || e.Private || p.slot(e).Base.ID == "" {
				return bad
			}
			e.size = p.slot(e).Base.Size
		case e.Inline != nil:
			p.inline += len(e.Inline)
			if len(e.Inline) > pairInlineLimit || p.inline > pairInlineBudget {
				return bad
			}
			e.size, e.access = int64(len(e.Inline)), e.Modified
		default:
			fi, err := os.Lstat(p.blob(ino))
			if err != nil || !fi.Mode().IsRegular() {
				return bad
			}
			e.size, e.Modified, e.access = fi.Size(), fi.ModTime(), fi.ModTime()
		}
	}
	return nil
}

func openPair(ctx context.Context, api *drive, state, id string, budget int64, delay time.Duration) (_ *pairStore, err error) {
	data := filepath.Join(state, "data")
	if err := os.MkdirAll(data, 0700); err != nil {
		return nil, err
	}
	lock, err := os.OpenFile(filepath.Join(state, "lock"), os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, err
	}
	p := &pairStore{api: api, state: state, lock: lock, budget: budget, delay: delay, trashWidth: 4}
	defer func() {
		if err != nil {
			p.close()
		}
	}()
	if err = syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		return nil, fmt.Errorf("fs state busy: %w", err)
	}
	p.dir, err = os.Open(state)
	if err != nil {
		return nil, err
	}
	blobs, err := os.ReadDir(data)
	if err != nil {
		return nil, err
	}
	if err = p.load(ctx, id, len(blobs) == 0); err != nil {
		return nil, err
	}
	if p.RootID != "" {
		// Keep the other mounts and any caller sharing api at their own limit.
		p.changesReady = make(chan struct{}, 1)
		p.api = &drive{client: api.client, base: api.base, slots: make(chan struct{}, pinWidth)}
	}
	// A crash between durable creation and namespace publication can leave
	// an orphan. Preserve it, and never reuse its number.
	for _, blob := range blobs {
		if ino, err := strconv.ParseUint(blob.Name(), 10, 64); err == nil && ino >= p.Next {
			p.Next = ino + 1
		}
	}
	if err = pairSync(filepath.Dir(state)); err != nil {
		return nil, err
	}
	return p, nil
}

// Only misses can wait. A hit needs mu alone; on a miss release both
// locks and recheck linkage when the in-flight request finishes.
func (p *pairStore) ready(ctx context.Context, e *pairEntry) error {
	for e.loading != nil {
		wait := e.loading
		p.end()
		select {
		case <-ctx.Done():
			p.begin()
			return ctx.Err()
		case <-wait:
			p.begin()
		}
	}
	if p.Nodes[e.Ino] != e {
		return syscall.ENOENT
	}
	return p.failure
}

// A cold miss owns the loading signal until the locks are reacquired.
// Only use immutable inputs inside fetch; the inode may be unlinked.
func pairFill[T any](p *pairStore, e *pairEntry, fetch func() (T, error)) (T, error) {
	e.loading = make(chan struct{})
	p.end()
	data, err := fetch()
	p.begin()
	close(e.loading)
	e.loading = nil
	if p.Nodes[e.Ino] != e {
		err = syscall.ENOENT
	}
	return data, err
}

func (p *pairStore) list(ctx context.Context, d *pairEntry) error {
	if err := p.ready(ctx, d); err != nil {
		return err
	}
	if !d.dir() {
		return syscall.ENOTDIR
	}
	if d.Listed {
		return nil
	}
	id := p.folderID(d)
	entries, err := pairFill(p, d, func() (map[string]item, error) { return p.api.list(ctx, id, "") })
	if err != nil {
		return err
	}
	d.Listed = true
	delta := edits(d)
	for name, f := range entries {
		if p.RootID == "" && pairSkip(name) {
			continue
		}
		mode := uint32(syscall.S_IFREG | 0600)
		if f.dir() {
			mode = syscall.S_IFDIR | 0700
		}
		if !f.at(id, name) || (!f.dir() && f.MD5Checksum == "") {
			d.setSlot(name, &pairSlot{Blocked: true})
		} else {
			e := p.insert(d, name, mode)
			e.Modified, e.size, e.Private = f.ModifiedTime, f.Size, false
			d.Children[name].Base = f
			delta.node(e)
		}
		delta.link(d, name)
	}
	return p.commit(delta)
}

// A clean, unopened blob is disposable only after clearing Cached durably.
func (p *pairStore) trim() {
	var clean []*pairEntry
	var total int64
	for _, e := range p.Nodes {
		if e.Cached && !e.Private && !e.Dirty && e.opened == 0 && e.loading == nil && !p.pinned(e) {
			clean = append(clean, e)
			total += e.size
		}
	}
	if total <= p.budget {
		return
	}
	slices.SortFunc(clean, func(a, b *pairEntry) int { return a.access.Compare(b.access) })
	n := 0
	for total > p.budget {
		p.inline -= len(clean[n].Inline)
		clean[n].Inline = nil
		clean[n].Cached = false
		total -= clean[n].size
		n++
	}
	if p.commit(edits(clean[:n]...)) == nil {
		for _, e := range clean[:n] {
			os.Remove(p.blob(e.Ino))
		}
	}
}

func pairStatus(state, id string) error {
	dir, err := os.Open(state)
	if err != nil {
		return err
	}
	if err = syscall.Flock(int(dir.Fd()), syscall.LOCK_SH); err != nil {
		dir.Close()
		return err
	}
	idx, _, _, err := readPair(state, id)
	dir.Close()
	if err != nil {
		return err
	}
	var dirty, retained, private int
	for _, c := range idx.Changes {
		dirty++
		fmt.Printf("pending change=%d source=%q destination=%q attempts=%d retry=%s error=%q\n", c.Seq, c.Base.Name, c.Name, c.Attempts, c.Due.Format(time.RFC3339), c.LastError)
	}
	for _, e := range idx.Nodes {
		if e.Pinned {
			label := "pinned"
			if !idx.complete(e) {
				label = "pin-incomplete"
			}
			fmt.Printf("%s inode=%d name=%q\n", label, e.Ino, e.Name)
		}
		if e.Dirty {
			dirty++
			fmt.Printf("pending inode=%d parent=%d name=%q attempts=%d retry=%s error=%q\n", e.Ino, e.Parent, e.Name, e.Attempts, e.Due.Format(time.RFC3339), e.LastError)
		}
		if e.Private {
			private++
		}
		for _, s := range e.Children {
			if !s.Blocked && s.Ino == 0 {
				retained++
			}
		}
	}
	fmt.Printf("%d entries, %d pending, %d remote names retained/reserved, %d local only\n", len(idx.Nodes)-1, dirty, retained, private)
	return nil
}

func pairMount(dir string, p *pairStore) (*fuse.Server, error) {
	ttl := time.Minute
	opts := &fs.Options{EntryTimeout: &ttl, AttrTimeout: &ttl, NegativeTimeout: &ttl, NullPermissions: true}
	opts.DisableXAttrs = p.RootID == ""
	opts.Name = "drivepair-fs"
	if p.RootID != "" {
		opts.Name = "drivepair-auto"
		opts.ExtraCapabilities |= fuse.CAP_IOCTL_DIR
	}
	opts.FsName = "DrivePair-local"
	opts.Options = []string{"nosuid", "nodev", "noexec", "default_permissions"}
	return fs.Mount(dir, &pairNode{p: p, e: p.Nodes[1]}, opts)
}

func init() {
	historyCommand = runHistory
	pairCommand = runPair
	pinCommand = runPin
}

func autoID(auth []byte) string { return fmt.Sprintf("root:%x", sha256.Sum256(auth)) }

func runPair(args []string) error {
	flags := flag.NewFlagSet("fs", flag.ContinueOnError)
	id := flags.String("folder", "", "exclusive Drive subfolder ID")
	auto := flags.Bool("my-drive", false, "experimental local-first My Drive; queue moves and trash")
	write := flags.Bool("write-back", false, "explicitly enable local writes and background uploads")
	buffered := flags.Bool("buffered", false, "defer namespace/inline close sync until fsync or background flush (power-loss window)")
	status := flags.Bool("status", false, "inspect local queue without mounting or connecting")
	budget := flags.Int64("cache-mib", 2048, "soft budget for closed clean files")
	delay := flags.Duration("debounce", 2*time.Second, "quiet time before upload")
	if err := flags.Parse(args); err != nil {
		return err
	}
	validScope := regexp.MustCompile(`^[a-zA-Z0-9_-]+$`).MatchString(*id) && *id != "root"
	if *auto {
		validScope = *id == "" && !*buffered
	}
	if !validScope || *budget < 0 || *budget > 1<<40 || *delay < 0 ||
		*status == *write || (*status && (*buffered || flags.NArg() != 0)) || (*write && flags.NArg() != 1) {
		return errors.New("usage: drivepair fs (--my-drive | --folder ID) {--status | --write-back [--buffered] [--debounce 2s] [--cache-mib 2048] EMPTY_DIRECTORY}")
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return err
	}
	base := filepath.Join(home, ".drivepair")
	state := filepath.Join(base, "fs-v1", *id)
	if *auto {
		state = filepath.Join(base, "fs-auto-v1")
		auth, err := os.ReadFile(filepath.Join(base, "auth.json"))
		if err != nil {
			return err
		}
		// A changed credential file must not silently replay another account's work.
		*id = autoID(auth)
	}
	if *status {
		return pairStatus(state, *id)
	}
	dir, err := filepath.Abs(flags.Arg(0))
	if err != nil {
		return err
	}
	dir, err = filepath.EvalSymlinks(dir)
	if err != nil {
		return err
	}
	base, err = filepath.EvalSymlinks(base)
	if err != nil {
		return err
	}
	rel, err := filepath.Rel(base, dir)
	entries, readErr := os.ReadDir(dir)
	if err != nil || filepath.IsLocal(rel) || readErr != nil || len(entries) != 0 || dir == filepath.Join(home, "Drive") {
		return errors.New("choose an existing empty mountpoint outside ~/.drivepair, not ~/Drive")
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	api, err := driveClient(ctx, base, true)
	if err != nil {
		return err
	}
	if *auto {
		lock, err := os.OpenFile(filepath.Join(base, "go.lock"), os.O_CREATE|os.O_RDWR, 0600)
		if err != nil {
			return err
		}
		defer lock.Close()
		if err = syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
			return fmt.Errorf("another My Drive mount is active: %w", err)
		}
	}
	p, err := openPair(ctx, api, state, *id, *budget*MiB, *delay)
	if err != nil {
		return err
	}
	defer p.close()
	p.buffered = *buffered
	if p.buffered {
		fmt.Fprintln(os.Stderr, "fs: buffered; use fsync for local durability, close and rename alone may not survive power loss")
	}
	server, err := pairMount(dir, p)
	if err != nil {
		return err
	}
	go func() { server.Wait(); cancel() }()
	signals := make(chan os.Signal, 1)
	signal.Notify(signals, os.Interrupt, syscall.SIGTERM)
	defer signal.Stop(signals)
	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case <-signals:
				if err := server.Unmount(); err != nil {
					fmt.Fprintln(os.Stderr, err)
				}
			}
		}
	}()
	fmt.Println("Mounted", dir, "(local fsync; background write-back; Ctrl+C to unmount)")
	p.worker(ctx)
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.failure
}
