package proxy

import (
	"context"
	"crypto/sha256"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"sync"
)

var hotRangeRE = regexp.MustCompile(`(?i)^bytes=([0-9]*)-([0-9]*)$`)
var hotTagRE = regexp.MustCompile(`^"[!#-~]{1,256}"$`)

func hotRange(rg string, size int64) (int64, int64, bool) {
	m := hotRangeRE.FindStringSubmatch(rg)
	if m == nil || size <= 0 {
		return 0, 0, false
	}
	if m[1] == "" {
		n, err := strconv.ParseInt(m[2], 10, 64)
		return max(0, size-n), size - 1, err == nil && n > 0
	}
	start, err := strconv.ParseInt(m[1], 10, 64)
	if err != nil || start >= size {
		return 0, 0, false
	}
	end := size - 1
	if m[2] != "" {
		end, err = strconv.ParseInt(m[2], 10, 64)
	}
	return start, min(end, size-1), err == nil && end >= start
}

func hotAllowed(h http.Header) bool {
	cc := strings.ToLower(strings.Join(h.Values("Cache-Control"), ","))
	return !strings.Contains(cc, "no-store") && !strings.Contains(cc, "private")
}

func hotRequestKey(r *http.Request, target *url.URL, out http.Header, ip string) (hotKey, bool) {
	if r.Method != http.MethodGet || !directPlayPathRE.MatchString(target.Path) ||
		m3u8PathRE.MatchString(target.Path) || strings.HasSuffix(strings.ToLower(target.Path), ".mpd") ||
		!hotAllowed(r.Header) || len(r.Header.Values("Range")) > 1 {
		return hotKey{}, false
	}
	for _, name := range []string{"If-Range", "If-Match", "If-None-Match", "If-Modified-Since", "If-Unmodified-Since"} {
		if len(r.Header.Values(name)) != 0 {
			return hotKey{}, false
		}
	}
	if rg := out.Get("Range"); rg != "" && !hotRangeRE.MatchString(rg) {
		return hotKey{}, false
	}
	// Preserve both identities around impersonation. Only the digest survives.
	hash := sha256.New()
	fmt.Fprintf(hash, "%s\x00%s\x00%s\x00%s\x00", r.Host, r.URL.RequestURI(), target.String(), ip)
	for _, headers := range []http.Header{r.Header, out} {
		hdr := headers.Clone()
		deleteHeaders(hdr, "Range", "Connection", "Keep-Alive", "Proxy-Connection")
		_ = hdr.Write(hash)
		hash.Write([]byte{0})
	}
	return hotKey(hash.Sum(nil)), true
}

func hotResponse(res *http.Response, rg string) (hotVersion, int64, bool) {
	h := res.Header
	tag := h.Get("ETag")
	if res.Request == nil || res.Request.URL == nil || res.Uncompressed || len(h.Values("Content-Encoding")) != 0 ||
		len(h.Values("ETag")) != 1 || !hotTagRE.MatchString(tag) || !hotAllowed(h) || len(h.Values("Set-Cookie")) != 0 ||
		strings.Contains(strings.Join(h.Values("Vary"), ","), "*") || streamResumeMultipart(h) || !streamResumeResponseLooksLikeMedia(res) {
		return hotVersion{}, 0, false
	}
	v := hotVersion{etag: tag, size: res.ContentLength, url: sha256.Sum256([]byte(res.Request.URL.String()))}
	if rg == "" {
		return v, 0, res.StatusCode == 200 && v.size > 0 && streamResumeAcceptsBytes(h) && h.Get("Content-Range") == ""
	}
	start, end, total, ok := parseStreamContentRange(h.Get("Content-Range"))
	left, right, valid := hotRange(rg, total)
	v.size = total
	return v, start, res.StatusCode == 206 && ok && valid && len(h.Values("Content-Range")) == 1 && start == left && end == right && res.ContentLength == end-start+1
}

type hotBody struct {
	io.ReadCloser
	cache         *hotCache
	key           hotKey
	version       hotVersion
	pos, frontEnd int64
	prefix        []byte
	cached        int64
	release       sync.Once
	reserved      int64
}

func (b *hotBody) releasePrefix() { b.release.Do(func() { releaseStreamBytes(b.reserved) }) }
func (b *hotBody) Close() error   { b.releasePrefix(); return b.ReadCloser.Close() }

func (b *hotBody) Read(p []byte) (int, error) {
	if len(b.prefix) > 0 {
		n := copy(p, b.prefix)
		b.cached += int64(n)
		b.prefix = b.prefix[n:]
		if len(b.prefix) == 0 {
			b.prefix = nil
			b.releasePrefix()
		}
		return n, nil
	}
	n, err := b.ReadCloser.Read(p)
	pos := b.pos
	b.pos += int64(n)
	if n > 0 && b.pos <= b.version.size {
		first := min(b.pos, max(pos, b.frontEnd))
		if first > pos {
			b.cache.put(b.key, b.version, pos, p[:first-pos])
		}
		tail := max(first, b.version.size-hotTail)
		if tail < b.pos {
			b.cache.put(b.key, b.version, tail, p[tail-pos:n])
		}
	}
	return n, err
}

func hotReadBytes(body io.ReadCloser) int64 {
	if b, ok := body.(*cancelOnCloseBody); ok {
		body = b.ReadCloser
	}
	if b, ok := body.(*hotBody); ok {
		return b.cached
	}
	return 0
}

// A hit shifts only the origin Range. No cached byte is exposed until the
// same authenticated GET confirms the exact remaining span and version.
func (h *Handler) fetchHot(ctx context.Context, client *http.Client, r *http.Request, target *url.URL, out http.Header, ip string) (*http.Response, error) {
	fetch := func(hdr http.Header) (*http.Response, error) {
		return h.doFetch(ctx, client, target, r.Method, hdr, nil)
	}
	key, ok := hotRequestKey(r, target, out, ip)
	if !ok {
		return fetch(out)
	}
	rg := out.Get("Range")
	// After a short probe, players often reopen the same offset through EOF.
	// Shifting that request turns it into a bounded If-Range GET: rotating
	// redirect URLs require a second trip, and a fast cached prefix can hide
	// a stalled tail. Keep the player's seek intact. Still populate the cache
	// for later bounded reads, without allocating a prefix snapshot here.
	if strings.HasSuffix(rg, "-") && !rangeStartZero(rg) {
		SetAccessLogField(ctx, "hotCache", "seek-pass")
	} else if hit := h.hotCache.prefix(key, rg); hit != nil {
		shifted := out.Clone()
		next := hit.start + int64(len(hit.data))
		shifted.Set("Range", fmt.Sprintf("bytes=%d-%d", next, hit.end))
		shifted.Set("If-Range", hit.version.etag)
		res, err := fetch(shifted)
		if err != nil {
			releaseStreamBytes(int64(len(hit.data)))
			return res, err
		}
		v, _, valid := hotResponse(res, shifted.Get("Range"))
		if valid && v == hit.version {
			n := hit.end - hit.start + 1
			res.ContentLength = n
			res.Header.Set("Content-Length", strconv.FormatInt(n, 10))
			res.Header.Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", hit.start, hit.end, v.size))
			deleteHeaders(res.Header, "Content-MD5", "Digest", "Content-Digest")
			res.Request.Header = res.Request.Header.Clone()
			res.Request.Header.Set("Range", rg)
			res.Request.Header.Del("If-Range")
			res.Body = &hotBody{ReadCloser: res.Body, cache: h.hotCache, key: key, version: v, pos: next, frontEnd: hotFrontEnd(hit.start, v.size), prefix: hit.data, reserved: int64(len(hit.data))}
			SetAccessLogField(ctx, "hotCache", "hit")
			SetAccessLogField(ctx, "hotCacheBytes", len(hit.data))
			return res, nil
		}
		releaseStreamBytes(int64(len(hit.data)))
		if res.StatusCode >= 400 && res.StatusCode != http.StatusRequestedRangeNotSatisfiable && res.StatusCode != http.StatusPreconditionFailed && res.StatusCode != http.StatusBadRequest {
			SetAccessLogField(ctx, "hotCache", "bypass")
			return res, nil
		}
		h.hotCache.invalidate(key, hit.version)
		closeResponseBody(res)
		SetAccessLogField(ctx, "hotCache", "fallback")
	} else {
		SetAccessLogField(ctx, "hotCache", "miss")
	}
	res, err := fetch(out)
	if err != nil {
		return res, err
	}
	if v, start, valid := hotResponse(res, rg); valid {
		res.Body = &hotBody{ReadCloser: res.Body, cache: h.hotCache, key: key, version: v, pos: start, frontEnd: hotFrontEnd(start, v.size)}
	} else {
		SetAccessLogField(ctx, "hotCache", "bypass")
	}
	return res, nil
}

func hotFrontEnd(start, size int64) int64 {
	if start < hotHead {
		return min(hotHead, size)
	}
	return start + min(hotSeek, size-start)
}
