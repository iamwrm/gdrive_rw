package main

import (
	"bytes"
	"context"
	"crypto/md5"
	"encoding/json"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"net/textproto"
	"net/url"
	"os"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"
)

const host = "https://www.googleapis.com"
const folder = "application/vnd.google-apps.folder"
const fields = "id,name,mimeType,size,version,parents,trashed,md5Checksum,modifiedTime"
const files = "/drive/v3/files"

type item struct {
	ID, Name, MimeType, Version, MD5Checksum string
	Size                                     int64 `json:"size,string,omitempty"`
	Parents                                  []string
	Trashed                                  bool
	ModifiedTime                             time.Time
}

func (f item) dir() bool { return f.MimeType == folder }
func (f item) visible() bool {
	return f.Name != "" && len(f.Name) <= 255 && f.Name != "." && f.Name != ".." && !strings.ContainsAny(f.Name, "/\x00") && (f.dir() || !strings.HasPrefix(f.MimeType, "application/vnd.google-apps."))
}

type drive struct {
	client *http.Client
	base   string
	slots  chan struct{}
}

type rateLimit struct{ until time.Time }

func (e *rateLimit) Error() string { return "Drive rate limited" }
func (e *rateLimit) Unwrap() error { return syscall.EAGAIN }

func driveLimit(r *http.Response) error {
	if r.StatusCode == http.StatusForbidden {
		var reply struct {
			Error struct{ Errors []struct{ Reason string } }
		}
		_ = json.NewDecoder(io.LimitReader(r.Body, 16<<10)).Decode(&reply)
		quota := false
		for _, e := range reply.Error.Errors {
			if e.Reason == "userRateLimitExceeded" || e.Reason == "rateLimitExceeded" {
				quota = true
			}
		}
		if !quota {
			return syscall.EACCES
		}
	}
	retry := r.Header.Get("Retry-After")
	until, _ := http.ParseTime(retry)
	if secs, err := strconv.ParseUint(retry, 10, 32); err == nil {
		until = time.Now().Add(time.Duration(secs) * time.Second)
	}
	return &rateLimit{until}
}

func (d *drive) request(ctx context.Context, method, path string, body io.Reader, headers map[string]string, consume func(*http.Response) error) error {
	select {
	case d.slots <- struct{}{}:
		defer func() { <-d.slots }()
	case <-ctx.Done():
		return ctx.Err()
	}
	if strings.HasPrefix(path, "/") {
		path = d.base + path
	}
	if !strings.HasPrefix(path, d.base+"/") {
		return syscall.EACCES
	}
	r, err := http.NewRequestWithContext(ctx, method, path, body)
	if err != nil {
		return syscall.EIO
	}
	for k, v := range headers {
		r.Header.Set(k, v)
	}
	if file, ok := body.(*os.File); ok {
		info, e := file.Stat()
		if e != nil {
			return e
		}
		r.ContentLength = info.Size()
		r.Body = io.NopCloser(file)
	}
	res, err := d.client.Do(r)
	if err != nil {
		return syscall.EIO
	}
	defer res.Body.Close()
	switch res.StatusCode {
	case 404:
		return syscall.ENOENT
	case 403, 429:
		return driveLimit(res)
	case 401:
		return syscall.EACCES
	case 412:
		return syscall.ESTALE
	case 500, 502, 503, 504:
		return syscall.EAGAIN
	}
	if res.StatusCode < 200 || res.StatusCode >= 300 {
		return fmt.Errorf("Drive HTTP %d", res.StatusCode)
	}
	return consume(res)
}
func decode(dst any) func(*http.Response) error {
	return func(r *http.Response) error { return json.NewDecoder(r.Body).Decode(dst) }
}

func (d *drive) meta(ctx context.Context, id string) (item, error) {
	var f item
	err := d.request(ctx, "GET", files+"/"+url.PathEscape(id)+"?fields="+fields, nil, nil, decode(&f))
	if err == nil && f.Trashed {
		err = syscall.ENOENT
	}
	return f, err
}

var driveEscaper = strings.NewReplacer("\\", "\\\\", "'", "\\'")

func quote(s string) string { return "'" + driveEscaper.Replace(s) + "'" }

type driveTarget struct{ parent, name string }

func (t driveTarget) predicate(suffix string) string {
	q := quote(t.parent) + " in parents" + suffix
	if t.name != "" {
		q += " and name = " + quote(t.name)
	}
	return q
}

func addMatch[K comparable](out map[K]item, key K, f item) {
	if _, ok := out[key]; ok {
		f = item{}
	}
	out[key] = f
}

func (d *drive) list(ctx context.Context, parent, name string) (map[string]item, error) {
	out := map[string]item{}
	q := driveTarget{parent, name}.predicate(" and trashed = false")
	err := d.listPages(ctx, q, func(f item) error {
		addMatch(out, f.Name, f)
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (d *drive) listTargets(ctx context.Context, targets []driveTarget) (map[driveTarget]item, error) {
	out := make(map[driveTarget]item)
	for len(targets) != 0 {
		var terms []string
		size := 0
		for _, t := range targets {
			term := "(" + t.predicate("") + ")"
			size += len(url.QueryEscape(term)) + len(" or ")
			if size > 1500 && len(terms) != 0 {
				break
			}
			terms = append(terms, term)
		}
		group := targets[:len(terms)]
		q := "trashed = false and (" + strings.Join(terms, " or ") + ")"
		if len(group) == 1 {
			q = group[0].predicate(" and trashed = false")
		}
		err := d.listPages(ctx, q, func(f item) error {
			if len(f.Parents) != 1 || f.Trashed {
				return syscall.EIO
			}
			key := driveTarget{f.Parents[0], f.Name}
			if !slices.Contains(group, key) {
				key.name = ""
				if !slices.Contains(group, key) {
					return syscall.EIO
				}
			}
			addMatch(out, key, f)
			return nil
		})
		if err != nil {
			return nil, err
		}
		targets = targets[len(group):]
	}
	return out, nil
}

func (d *drive) listPages(ctx context.Context, q string, visit func(item) error) error {
	v := url.Values{"q": {q}, "fields": {"nextPageToken,incompleteSearch,files(" + fields + ")"}, "pageSize": {"1000"}}
	for {
		var page struct {
			NextPageToken    string
			IncompleteSearch bool
			Files            []item
		}
		if err := d.request(ctx, "GET", files+"?"+v.Encode(), nil, nil, decode(&page)); err != nil {
			return err
		}
		if page.IncompleteSearch {
			return syscall.EIO
		}
		for _, f := range page.Files {
			if err := visit(f); err != nil {
				return err
			}
		}
		if page.NextPageToken == "" {
			return nil
		}
		v.Set("pageToken", page.NextPageToken)
	}
}

func (d *drive) chunk(ctx context.Context, f item, start, end int64) ([]byte, error) {
	var data []byte
	err := d.request(ctx, "GET", files+"/"+url.PathEscape(f.ID)+"?alt=media", nil, map[string]string{"Range": fmt.Sprintf("bytes=%d-%d", start, end-1), "Accept-Encoding": "identity"}, func(r *http.Response) error {
		if r.StatusCode == 206 {
			if r.Header.Get("Content-Range") != fmt.Sprintf("bytes %d-%d/%d", start, end-1, f.Size) {
				return syscall.EIO
			}
		} else if r.StatusCode != 200 || start != 0 || end != f.Size {
			return syscall.EIO
		}
		buf := bytes.NewBuffer(make([]byte, 0, end-start+bytes.MinRead))
		n, err := buf.ReadFrom(io.LimitReader(r.Body, end-start+1))
		if n != end-start {
			return syscall.EIO
		}
		data = buf.Bytes()
		return err
	})
	if err != nil {
		return nil, err
	}
	now, err := d.meta(ctx, f.ID)
	if err != nil {
		return nil, err
	}
	if now.Version != f.Version {
		return nil, syscall.ESTALE
	}
	return data, nil
}

func (d *drive) mkdir(ctx context.Context, parent, name, id string) (item, error) {
	meta := map[string]any{"name": name, "parents": []string{parent}, "mimeType": folder}
	if id != "" {
		meta["id"] = id
	}
	body, _ := json.Marshal(meta)
	var f item
	err := d.request(ctx, "POST", files+"?fields="+fields, bytes.NewReader(body), map[string]string{"Content-Type": "application/json"}, decode(&f))
	return f, err
}

func (d *drive) upload(ctx context.Context, old item, parent string, file *os.File) (item, error) {
	var out item
	if _, e := file.Seek(0, 0); e != nil {
		return out, e
	}
	hash := md5.New()
	size, e := io.Copy(hash, file)
	if e != nil {
		return out, e
	}
	if _, e = file.Seek(0, 0); e != nil {
		return out, e
	}
	return d.uploadReserved(ctx, old, parent, file, size, fmt.Sprintf("%x", hash.Sum(nil)), size == 0, "")
}

func (d *drive) uploadReserved(ctx context.Context, old item, parent string, body io.Reader, size int64, sum string, small bool, createID string) (item, error) {
	var out item
	var e error
	path, method := "/upload"+files, "POST"
	meta := map[string]any{}
	if old.ID != "" {
		now, e := d.meta(ctx, old.ID)
		if e != nil {
			return out, e
		}
		unchanged := old.MD5Checksum != "" && old.MD5Checksum == now.MD5Checksum && old.Size == now.Size
		if (now.Version != old.Version && !unchanged) || now.Name != old.Name || len(now.Parents) != 1 || now.Parents[0] != parent {
			return out, syscall.ESTALE
		}
		path += "/" + url.PathEscape(old.ID)
		method = "PATCH"
	} else {
		if createID == "" {
			m, e := d.list(ctx, parent, old.Name)
			if e != nil {
				return out, e
			}
			if len(m) > 0 {
				return out, syscall.EEXIST
			}
		} else {
			meta["id"] = createID
		}
		meta["name"] = old.Name
		meta["parents"] = []string{parent}
	}
	b, _ := json.Marshal(meta)
	if small {
		var data bytes.Buffer
		data.Grow(int(size) + 1024)
		w := multipart.NewWriter(&data)
		part, err := w.CreatePart(textproto.MIMEHeader{"Content-Type": {"application/json; charset=UTF-8"}})
		if err != nil {
			return out, err
		}
		if _, err = part.Write(b); err != nil {
			return out, err
		}
		part, err = w.CreatePart(textproto.MIMEHeader{"Content-Type": {"application/octet-stream"}})
		if err != nil {
			return out, err
		}
		if _, err = io.Copy(part, body); err != nil {
			return out, err
		}
		if err = w.Close(); err != nil {
			return out, err
		}
		e = d.request(ctx, method, path+"?uploadType=multipart&fields="+fields, &data, map[string]string{"Content-Type": "multipart/related; boundary=" + w.Boundary()}, decode(&out))
	} else {
		var session string
		e = d.request(ctx, method, path+"?uploadType=resumable&fields="+fields, bytes.NewReader(b), map[string]string{"Content-Type": "application/json", "X-Upload-Content-Length": fmt.Sprint(size), "X-Upload-Content-Type": "application/octet-stream"}, func(r *http.Response) error { session = r.Header.Get("Location"); return nil })
		if e == nil {
			e = d.request(ctx, "PUT", session, body, map[string]string{"Content-Type": "application/octet-stream"}, decode(&out))
		}
	}
	if e == nil && (out.ID == "" || out.MD5Checksum != sum || out.Size != size) {
		e = syscall.EIO
	}
	return out, e
}
