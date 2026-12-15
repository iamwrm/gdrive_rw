//go:build drivepairbench

package main

import (
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"time"
)

// Only linked into benchmark builds. Never log URLs, headers, IDs or bodies.
func init() { http.DefaultTransport = benchTransport{http.DefaultTransport} }

type benchTransport struct{ http.RoundTripper }

type benchBody struct {
	io.ReadCloser
	bytes  int64
	finish func(int64)
}

func (b *benchBody) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	b.bytes += int64(n)
	return n, err
}
func (b *benchBody) Close() error {
	err := b.ReadCloser.Close()
	b.finish(b.bytes)
	return err
}
func (t benchTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	kind := "other"
	switch {
	case r.URL.Hostname() == "oauth2.googleapis.com":
		kind = "token"
	case r.Method == "PUT":
		kind = "upload"
	case r.URL.Query().Get("uploadType") == "multipart":
		kind = "multipart"
	case strings.HasPrefix(r.URL.Path, "/upload/"):
		kind = "session"
	case r.Method == "POST":
		kind = "mkdir"
	case r.URL.Query().Get("alt") == "media":
		kind = "media"
	case r.URL.Path == files:
		kind = "list"
	default:
		kind = "meta"
	}
	start := time.Now()
	res, err := t.RoundTripper.RoundTrip(r)
	if err != nil {
		fmt.Fprintln(os.Stderr, "API", kind, 0, time.Since(start).Microseconds(), 0, 0)
		return nil, err
	}
	res.Body = &benchBody{ReadCloser: res.Body, finish: func(n int64) {
		fmt.Fprintln(os.Stderr, "API", kind, res.StatusCode, time.Since(start).Microseconds(), r.ContentLength, n)
	}}
	return res, nil
}
