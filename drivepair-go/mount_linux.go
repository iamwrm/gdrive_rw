package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"maps"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"sort"
	"sync"
	"syscall"
	"time"

	"github.com/hanwen/go-fuse/v2/fs"
	"github.com/hanwen/go-fuse/v2/fuse"
	"golang.org/x/oauth2"
)

type volume struct {
	api      *drive
	cache    *cache
	home     string
	maxWrite int64
	ttl      time.Duration
	edits    sync.Mutex // serialize namespace changes and write opens, not reads
	mu       sync.Mutex
	writer   *node
	dirs     sync.Map // Drive folder ID -> *listing
}
type node struct {
	fs.Inode
	v       *volume
	mu      sync.Mutex
	f       item
	parent  string
	expires time.Time
	staged  int64
	writing bool
}

func errno(e error) syscall.Errno {
	if e == nil {
		return 0
	}
	var n syscall.Errno
	if errors.As(e, &n) {
		return n
	}
	if errors.Is(e, context.Canceled) {
		return syscall.EINTR
	}
	return syscall.EIO
}
func (v *volume) mode(f item) uint32 {
	mode := uint32(syscall.S_IFREG | 0600)
	if f.dir() {
		mode = syscall.S_IFDIR | 0700
	}
	if v.maxWrite == 0 {
		mode &^= 0222
	}
	return mode
}
func (n *node) info(ctx context.Context) (item, error) {
	return n.metadata(ctx, false)
}

func (n *node) metadata(ctx context.Context, recheckParent bool) (item, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.f.Trashed {
		return item{}, syscall.ENOENT
	}
	if n.f.ID != "" && !n.writing && (time.Now().After(n.expires) || recheckParent && n.parent != "") {
		f, e := n.v.api.meta(ctx, n.f.ID)
		if e != nil {
			return item{}, e
		}
		if f.ID != n.f.ID || f.dir() != n.f.dir() || (n.parent != "" && !f.at(n.parent, n.f.Name)) {
			return item{}, syscall.ESTALE
		}
		n.f = f
		n.expires = time.Now().Add(n.v.ttl)
	}
	f := n.f
	if n.writing {
		f.Size = n.staged
	}
	return f, nil
}
func (n *node) attr(f item, a *fuse.Attr) {
	a.Mode = n.v.mode(f)
	a.Size = uint64(f.Size)
	a.Nlink = 1
	a.Uid = uint32(os.Getuid())
	a.Gid = uint32(os.Getgid())
	if !f.ModifiedTime.IsZero() {
		a.SetTimes(nil, &f.ModifiedTime, &f.ModifiedTime)
	}
}
func (n *node) Getattr(ctx context.Context, h fs.FileHandle, out *fuse.AttrOut) syscall.Errno {
	f, e := n.info(ctx)
	if e != nil {
		return errno(e)
	}
	n.attr(f, &out.Attr)
	return 0
}
func (n *node) child(ctx context.Context, id string, f item, out *fuse.EntryOut) (*fs.Inode, *node) {
	x := &node{v: n.v, f: f, parent: id, expires: time.Now().Add(n.v.ttl)}
	x.attr(f, &out.Attr)
	return n.NewInode(ctx, x, fs.StableAttr{Mode: out.Mode & syscall.S_IFMT}), x
}

// Snapshot the writer and its name together, before Release allows a move.
func (v *volume) writerIn(parent string) (*node, item) {
	v.mu.Lock()
	defer v.mu.Unlock()
	if w := v.writer; w != nil && w.parent == parent {
		w.mu.Lock()
		defer w.mu.Unlock()
		f := w.f
		f.Size = w.staged
		return w, f
	}
	return nil, item{}
}

func (n *node) Lookup(ctx context.Context, name string, out *fuse.EntryOut) (*fs.Inode, syscall.Errno) {
	p, e := n.info(ctx)
	if e != nil {
		return nil, errno(e)
	}
	if w, f := n.v.writerIn(p.ID); w != nil && f.Name == name {
		w.attr(f, &out.Attr)
		return &w.Inode, 0
	}
	m, e := n.v.list(ctx, p.ID, name)
	if e != nil {
		return nil, errno(e)
	}
	f, ok := m[name]
	if !ok {
		return nil, syscall.ENOENT
	}
	if f.ID == "" {
		return nil, syscall.ENOTUNIQ
	}
	if !f.visible() {
		return nil, syscall.ENOTSUP
	}
	in, _ := n.child(ctx, p.ID, f, out)
	return in, 0
}
func (n *node) Readdir(ctx context.Context) (fs.DirStream, syscall.Errno) {
	p, e := n.info(ctx)
	if e != nil {
		return nil, errno(e)
	}
	m, e := n.v.list(ctx, p.ID, "")
	if e != nil {
		return nil, errno(e)
	}
	if w, f := n.v.writerIn(p.ID); w != nil {
		m = maps.Clone(m)
		m[f.Name] = f
	}
	entries := make([]fuse.DirEntry, 0, len(m))
	for name, f := range m {
		if f.visible() {
			entries = append(entries, fuse.DirEntry{Name: name, Mode: n.v.mode(f)})
		}
	}
	sort.Slice(entries, func(i, j int) bool { return entries[i].Name < entries[j].Name })
	return fs.NewListDirStream(entries), 0
}
func (n *node) Mkdir(ctx context.Context, name string, mode uint32, out *fuse.EntryOut) (*fs.Inode, syscall.Errno) {
	n.v.edits.Lock()
	defer n.v.edits.Unlock()
	p, e := n.checkNew(ctx, name)
	if e != nil {
		return nil, errno(e)
	}
	b, _ := json.Marshal(map[string]any{"name": name, "mimeType": folder, "parents": []string{p.ID}})
	var f item
	defer n.v.dirs.Delete(p.ID)
	e = n.v.api.request(ctx, "POST", files+"?fields="+fields, bytes.NewReader(b), map[string]string{"Content-Type": "application/json"}, decode(&f))
	if e != nil {
		return nil, errno(e)
	}
	in, _ := n.child(ctx, p.ID, f, out)
	return in, 0
}
func (n *node) Create(ctx context.Context, name string, flags, mode uint32, out *fuse.EntryOut) (*fs.Inode, fs.FileHandle, uint32, syscall.Errno) {
	n.v.edits.Lock()
	defer n.v.edits.Unlock()
	p, e := n.checkNew(ctx, name)
	if e != nil {
		return nil, nil, 0, errno(e)
	}
	in, x := n.child(ctx, p.ID, item{Name: name, MimeType: "application/octet-stream"}, out)
	h, ff, err := x.open(ctx, syscall.O_WRONLY|syscall.O_TRUNC)
	if err != 0 {
		return nil, nil, 0, err
	}
	return in, h, ff, 0
}

func mount(args []string) error {
	flags := flag.NewFlagSet("mount", flag.ContinueOnError)
	id := flags.String("folder", "root", "My Drive folder ID")
	budget := flags.Int64("cache-mib", 512, "disk block budget in MiB")
	writes := flags.Int64("write-mib", 0, "enable writes with staging limit in MiB")
	ttl := flags.Duration("ttl", 15*time.Second, "metadata lifetime")
	if e := flags.Parse(args); e != nil {
		return e
	}
	if flags.NArg() != 1 || *ttl < 0 || *budget < 0 || *writes < 0 || *budget > 1<<40 || *writes > 1<<40 {
		return errors.New("usage: drivepair mount [options] DIRECTORY")
	}
	home, e := os.UserHomeDir()
	if e != nil {
		return e
	}
	home = filepath.Join(home, ".drivepair")
	data, e := os.ReadFile(filepath.Join(home, "auth.json"))
	if e != nil {
		return e
	}
	var c credentials
	if json.Unmarshal(data, &c) != nil || c.Refresh == "" || c.ID == "" || c.Secret == "" {
		return errors.New("invalid credentials, run login")
	}
	if c.ReadOnly && *writes != 0 {
		return errors.New("read-only authorization; login with --allow-write to enable writes")
	}
	lock, e := os.OpenFile(filepath.Join(home, "go.lock"), os.O_CREATE|os.O_RDWR, 0600)
	if e != nil {
		return e
	}
	defer lock.Close()
	if e = syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); e != nil {
		return e
	}
	dir, e := filepath.Abs(flags.Arg(0))
	if e != nil {
		return e
	}
	if e = os.MkdirAll(dir, 0700); e != nil {
		return e
	}
	dir, e = filepath.EvalSymlinks(dir)
	if e != nil {
		return e
	}
	entries, e := os.ReadDir(dir)
	if e != nil {
		return e
	}
	if len(entries) > 0 || dir == filepath.Join(home, "go-cache") {
		return errors.New("choose an empty directory outside ~/.drivepair")
	}
	if _, e = os.Stat("/dev/fuse"); e != nil {
		return e
	}
	ctx := context.WithValue(context.Background(), oauth2.HTTPClient, &http.Client{Timeout: 30 * time.Second})
	conf := c.config()
	client := conf.Client(ctx, &oauth2.Token{RefreshToken: c.Refresh})
	client.Timeout = 30 * time.Minute
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	d := &drive{client, host, make(chan struct{}, 8)}
	root, e := d.meta(ctx, *id)
	if e != nil {
		return e
	}
	if !root.dir() {
		return syscall.ENOTDIR
	}
	cache, e := newCache(filepath.Join(home, "go-cache"), *budget*MiB)
	if e != nil {
		return e
	}
	v := &volume{api: d, cache: cache, home: home, maxWrite: *writes * MiB, ttl: *ttl}
	r := &node{v: v, f: root, expires: time.Now().Add(*ttl)}
	opts := &fs.Options{EntryTimeout: ttl, AttrTimeout: ttl}
	opts.Name = "drivepair"
	opts.FsName = "DrivePair"
	opts.Options = []string{"nosuid", "nodev", "noexec"}
	if *writes == 0 {
		opts.Options = append(opts.Options, "ro")
	}
	server, e := fs.Mount(dir, r, opts)
	if e != nil {
		return e
	}
	fmt.Println("Mounted", dir, "(Ctrl+C to unmount)")
	signals := make(chan os.Signal, 1)
	signal.Notify(signals, os.Interrupt, syscall.SIGTERM)
	defer signal.Stop(signals)
	go func() {
		for range signals {
			if e := server.Unmount(); e != nil {
				fmt.Fprintln(os.Stderr, e)
			} else {
				return
			}
		}
	}()
	server.Wait()
	return nil
}
