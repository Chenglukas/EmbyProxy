package proxy

import (
	"bytes"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"sync"
	"time"
)

const (
	// A probe entry is only a hint that the file behind one authenticated URL
	// has this total length, validator headers and first byte. Keep it short so
	// a replaced file cannot make the proxy answer stale probes for long.
	streamProbeCacheTTL        = 5 * time.Minute
	streamProbeCacheMaxEntries = 2048
)

var streamProbeRangeRE = regexp.MustCompile(`(?i)^bytes=0-0$`)

type streamProbeEntry struct {
	total        int64
	header       http.Header
	validator    string
	firstByte    byte
	hasFirstByte bool
	expires      time.Time
}

type streamProbeCache struct {
	mu      sync.Mutex
	entries map[hotKey]streamProbeEntry
	now     func() time.Time
}

func newStreamProbeCache() *streamProbeCache {
	return &streamProbeCache{entries: map[hotKey]streamProbeEntry{}, now: time.Now}
}

func (c *streamProbeCache) remember(key hotKey, total int64, validator string, header http.Header) {
	if c == nil || total <= 0 {
		return
	}
	stored := http.Header{}
	for _, name := range []string{"Content-Type", "ETag", "Last-Modified"} {
		if values := header.Values(name); len(values) > 0 {
			stored[name] = append([]string(nil), values...)
		}
	}
	stored.Set("Accept-Ranges", "bytes")
	now := c.now()
	c.mu.Lock()
	defer c.mu.Unlock()
	entry := c.entries[key]
	if entry.total != total || validator == "" || entry.validator != validator {
		// A different size or validator is a different file version. Without a
		// strong validator we cannot prove a same-length body is unchanged, so
		// never carry the old first byte across either.
		entry = streamProbeEntry{total: total}
	}
	entry.total = total
	entry.validator = validator
	entry.header = stored
	entry.expires = now.Add(streamProbeCacheTTL)
	c.entries[key] = entry
	if len(c.entries) <= streamProbeCacheMaxEntries {
		return
	}
	for k, e := range c.entries {
		if !now.Before(e.expires) {
			delete(c.entries, k)
		}
	}
	for len(c.entries) > streamProbeCacheMaxEntries {
		for k := range c.entries {
			delete(c.entries, k)
			break
		}
	}
}

func (c *streamProbeCache) setFirstByte(key hotKey, total int64, validator string, b byte) {
	if c == nil {
		return
	}
	now := c.now()
	c.mu.Lock()
	defer c.mu.Unlock()
	entry, ok := c.entries[key]
	if !ok || entry.total != total || entry.validator != validator || !now.Before(entry.expires) {
		return
	}
	entry.firstByte = b
	entry.hasFirstByte = true
	c.entries[key] = entry
}

func (c *streamProbeCache) lookup(key hotKey) (streamProbeEntry, bool) {
	if c == nil {
		return streamProbeEntry{}, false
	}
	now := c.now()
	c.mu.Lock()
	defer c.mu.Unlock()
	entry, ok := c.entries[key]
	if !ok {
		return streamProbeEntry{}, false
	}
	if !now.Before(entry.expires) {
		delete(c.entries, key)
		return streamProbeEntry{}, false
	}
	entry.header = cloneHeader(entry.header)
	return entry, true
}

// firstByteTap records byte 0 when a real upstream response starts at offset 0.
// It sits outside any hot-cache wrapper and only observes reads.
type firstByteTap struct {
	io.ReadCloser
	key       hotKey
	total     int64
	validator string
	cache     *streamProbeCache
	done      bool
}

func (t *firstByteTap) Read(p []byte) (int, error) {
	n, err := t.ReadCloser.Read(p)
	if n > 0 && !t.done {
		t.done = true
		t.cache.setFirstByte(t.key, t.total, t.validator, p[0])
	}
	return n, err
}

// rememberStreamProbe learns the total file length and stable response headers
// from a real 200/206 media response. For a response that starts at byte 0 it
// also taps the first byte as the client consumes the body. Nothing extra is
// read from upstream, and error/redirect responses are ignored.
func (h *Handler) rememberStreamProbe(r *http.Request, target *url.URL, out http.Header, ip string, res *http.Response) {
	if h == nil || h.streamProbes == nil || r == nil || target == nil || res == nil || res.Body == nil || r.Method != http.MethodGet {
		return
	}
	if res.StatusCode != http.StatusOK && res.StatusCode != http.StatusPartialContent {
		return
	}
	if res.Uncompressed || len(res.Header.Values("Content-Encoding")) != 0 {
		return
	}
	key, ok := hotRequestKey(r, target, out, ip)
	if !ok {
		return
	}
	var total, start int64
	if res.StatusCode == http.StatusPartialContent {
		s, e, t, valid := parseStreamContentRange(res.Header.Get("Content-Range"))
		if !valid || t <= 0 || s < 0 || e < s || t <= e {
			return
		}
		total, start = t, s
	} else {
		if res.ContentLength <= 0 {
			return
		}
		total = res.ContentLength
	}
	validator := streamProbeValidator(res.Header)
	h.streamProbes.remember(key, total, validator, res.Header)
	if start == 0 {
		res.Body = &firstByteTap{ReadCloser: res.Body, key: key, total: total, validator: validator, cache: h.streamProbes}
	}
}

func streamProbeValidator(h http.Header) string {
	if len(h.Values("ETag")) == 1 && hotTagRE.MatchString(h.Get("ETag")) {
		return "etag:" + h.Get("ETag")
	}
	if modified := strings.TrimSpace(h.Get("Last-Modified")); modified != "" {
		if _, err := http.ParseTime(modified); err == nil {
			return "last-modified:" + modified
		}
	}
	return ""
}

// localStreamProbe answers an exact bytes=0-0 probe from cached metadata. It is
// deliberately limited to that one tiny range: it proves range support and the
// total length to the player without spending an upstream round trip.
func (h *Handler) localStreamProbe(r *http.Request, target *url.URL, out http.Header, ip string) (*http.Response, bool) {
	if h == nil || h.streamProbes == nil || r == nil || target == nil || r.Method != http.MethodGet {
		return nil, false
	}
	if !streamProbeRangeRE.MatchString(strings.TrimSpace(r.Header.Get("Range"))) {
		return nil, false
	}
	key, ok := hotRequestKey(r, target, out, ip)
	if !ok {
		return nil, false
	}
	entry, ok := h.streamProbes.lookup(key)
	if !ok || !entry.hasFirstByte || entry.total <= 0 {
		return nil, false
	}
	headers := cloneHeader(entry.header)
	headers.Set("Content-Range", fmt.Sprintf("bytes 0-0/%d", entry.total))
	headers.Set("Content-Length", "1")
	headers.Set("Accept-Ranges", "bytes")
	deleteHeaders(headers, "Content-Encoding", "Transfer-Encoding", "Content-MD5")
	return &http.Response{
		StatusCode:    http.StatusPartialContent,
		Status:        "206 Partial Content",
		Header:        headers,
		Body:          io.NopCloser(bytes.NewReader([]byte{entry.firstByte})),
		ContentLength: 1,
		Request:       r,
		Proto:         "HTTP/1.1",
		ProtoMajor:    1,
		ProtoMinor:    1,
	}, true
}
