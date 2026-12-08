package fetch

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync/atomic"
	"time"
)

// A large file is pulled over several connections at once (PLAN T33.17): one
// connection to the Hub ran at 5–38 MB/s for an hour on a link with 116 MB/s
// free. rangeReader fetches the next rangeConns chunks ahead and hands the
// bytes out IN ORDER, so everything behind it is the single stream's: the
// digest is taken as the bytes are written, the partial is always a whole
// prefix, and a resume starts where it ends.
const (
	rangeConns = 8
	// rangeChunk × rangeConns is the memory a pull holds (128 MiB).
	rangeChunk = 16 << 20
	rangeTries = 4
	// rangeTryLimit ends one attempt at one chunk: a connection that stalls is
	// replaced by a new one instead of holding the file for the client's hours.
	rangeTryLimit = 5 * time.Minute
)

// wantsRanges: the server serves ranges and there is enough left to share out.
func wantsRanges(resp *http.Response, from, size, chunk int64) bool {
	ranges := resp.StatusCode == http.StatusPartialContent || strings.EqualFold(resp.Header.Get("Accept-Ranges"), "bytes")
	return ranges && size-from > 2*chunk
}

type rangeResult struct {
	buf []byte
	err error
}

type rangeReader struct {
	ctx    context.Context // the pull's own, ended by Close
	cancel context.CancelFunc
	free   chan []byte           // the buffers: one per connection, so they bound both
	order  chan chan rangeResult // the chunks, first byte first
	cur    []byte                // what is left to hand out of `whole`
	whole  []byte
	err    error

	client  *http.Client
	fileURL string // the Hub's URL: it redirects to storage and takes the token
	token   string
	etag    string // the file every chunk must be of
	size    int64
	log     func(msg string, args ...any)
	direct  atomic.Pointer[url.URL] // where fileURL led last: asked first, so a chunk costs no redirect
}

// newRangeReader reads bytes from..size of the file first answered for.
func newRangeReader(ctx context.Context, opt Options, first *http.Response, fileURL string, from, size, chunk int64) *rangeReader {
	ctx, cancel := context.WithCancel(ctx)
	r := &rangeReader{ctx: ctx, cancel: cancel, free: make(chan []byte, rangeConns), order: make(chan chan rangeResult, rangeConns),
		client: perConnection(opt.HTTP), fileURL: fileURL, token: opt.Token, size: size, log: opt.Log.Info}
	if e := first.Header.Get("ETag"); !strings.HasPrefix(e, "W/") {
		r.etag = e
	}
	r.direct.Store(first.Request.URL)
	for range rangeConns {
		r.free <- make([]byte, chunk)
	}
	go func() {
		defer close(r.order)
		for off := from; off < size; off += chunk {
			var buf []byte
			select {
			case buf = <-r.free:
			case <-ctx.Done():
				return
			}
			buf = buf[:min(chunk, size-off)]
			res := make(chan rangeResult, 1)
			r.order <- res // never blocks: as many places as buffers
			go func() { res <- rangeResult{buf, r.chunk(ctx, off, buf)} }()
		}
	}()
	return r
}

// perConnection is c with one connection per request in flight. HTTP/2 puts
// them all on one connection, which is the limit being avoided.
func perConnection(c *http.Client) *http.Client {
	out := *c
	base := c.Transport
	if base == nil {
		base = http.DefaultTransport
	}
	if t, ok := base.(*http.Transport); ok {
		t = t.Clone()
		t.ForceAttemptHTTP2 = false
		t.TLSNextProto = map[string]func(string, *tls.Conn) http.RoundTripper{}
		if t.TLSClientConfig != nil {
			t.TLSClientConfig.NextProtos = nil
		}
		t.MaxIdleConnsPerHost = rangeConns
		out.Transport = t
	}
	return &out
}

func (r *rangeReader) Read(p []byte) (int, error) {
	for len(r.cur) == 0 {
		if r.err != nil {
			return 0, r.err
		}
		if r.whole != nil {
			r.free <- r.whole[:cap(r.whole)]
			r.whole = nil
		}
		res, ok := <-r.order
		if !ok {
			// A cancelled pull is not a short file: the caller keeps its partial.
			if r.err = r.ctx.Err(); r.err == nil {
				r.err = io.EOF
			}
			continue
		}
		got := <-res
		if got.err != nil {
			r.err = got.err
			r.cancel()
			continue
		}
		r.whole, r.cur = got.buf, got.buf
	}
	n := copy(p, r.cur)
	r.cur = r.cur[n:]
	return n, nil
}

// Close stops what is still being fetched.
func (r *rangeReader) Close() {
	r.cancel()
	r.client.CloseIdleConnections()
}

// chunk fills buf with the file's bytes from off, trying again on a connection
// that failed or stalled.
func (r *rangeReader) chunk(ctx context.Context, off int64, buf []byte) error {
	var err error
	for try := range rangeTries {
		if try > 0 {
			r.log("range failed, trying it again", "from", off, "try", try+1, "err", err)
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(time.Duration(try) * time.Second):
			}
		}
		// The storage URL first; after a failure the Hub's again, because a
		// signed storage URL expires during a long pull.
		u := r.fileURL
		if try == 0 {
			u = r.direct.Load().String()
		}
		if err = r.get(ctx, u, off, buf); err == nil {
			return nil
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
	}
	return fmt.Errorf("bytes %d-%d, %d tries: %w", off, off+int64(len(buf))-1, rangeTries, err)
}

func (r *rangeReader) get(ctx context.Context, u string, off int64, buf []byte) error {
	ctx, cancel := context.WithTimeout(ctx, rangeTryLimit)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return err
	}
	req.Header.Set("User-Agent", "opod-fetch")
	req.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", off, off+int64(len(buf))-1))
	if r.etag != "" {
		req.Header.Set("If-Range", r.etag) // another file by now = the whole of it, refused below
	}
	// The token is the Hub's: storage on another host never sees it, as on a redirect.
	if hub, perr := url.Parse(r.fileURL); r.token != "" && perr == nil && hub.Host == req.URL.Host {
		req.Header.Set("Authorization", "Bearer "+r.token)
	}
	resp, err := r.client.Do(req)
	if err != nil {
		return withoutQuery(err)
	}
	defer resp.Body.Close()
	start, total, ok := parseContentRange(resp.Header.Get("Content-Range"))
	if resp.StatusCode != http.StatusPartialContent || !ok || start != off || (total > 0 && total != r.size) {
		return fmt.Errorf("asked for bytes from %d of %d, the server answered %s, Content-Range %q", off, r.size, resp.Status, resp.Header.Get("Content-Range"))
	}
	if _, err := io.ReadFull(resp.Body, buf); err != nil {
		return withoutQuery(err)
	}
	r.direct.Store(resp.Request.URL)
	return nil
}

// withoutQuery takes the signature of a storage URL out of an error that is
// going to a log.
func withoutQuery(err error) error {
	var ue *url.Error
	if errors.As(err, &ue) {
		ue.URL, _, _ = strings.Cut(ue.URL, "?")
	}
	return err
}
