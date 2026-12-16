package proxy

import (
	"bytes"
	"errors"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"strings"

	"embyproxy/internal/storage"
)

func shouldRewriteHLS(r *http.Request, res *http.Response, headers http.Header, target *url.URL) bool {
	// Players may probe every URL with bytes=0-, including audio playlists.
	// Rewrite only a complete representation, never a playlist fragment.
	rg := r.Header.Get("Range")
	if r.Method != http.MethodGet || len(r.Header.Values("Range")) > 1 {
		return false
	}
	size := responseContentLength(res)
	if res.StatusCode == http.StatusPartialContent {
		start, end, total, ok := parseStreamContentRange(headers.Get("Content-Range"))
		if rg == "" || !ok || start != 0 || total <= 0 || end != total-1 || len(headers.Values("Content-Range")) != 1 ||
			(size > 0 && size != total) {
			return false
		}
		size = total
	} else if res.StatusCode != http.StatusOK || headers.Get("Content-Range") != "" {
		return false
	}
	// A bounded probe such as bytes=0-65535 often covers the entire list.
	// Never reinterpret a suffix, multi-range or short probe as a full GET.
	if rg != "" && !streamResumeInitialFullRange(rg) {
		// For chunked 200s only validate syntax here; verifyHLSRange
		// checks coverage against the actual wire length before rewriting.
		if size < 0 {
			size = 1
		}
		_, end, ok := hotRange(strings.TrimSpace(rg), size)
		if !ok || !rangeStartZero(rg) || end != size-1 {
			return false
		}
	}
	ct, _, _ := strings.Cut(headers.Get("Content-Type"), ";")
	switch strings.ToLower(strings.TrimSpace(ct)) {
	case "application/vnd.apple.mpegurl", "application/x-mpegurl", "audio/mpegurl", "audio/x-mpegurl":
		// A followed CDN redirect has a different root, not the node's.
		return res.Request == nil || res.Request.URL == nil || sameHost(res.Request.URL.String(), target.String())
	}
	return false
}

// verifyHLSRange runs only for same-origin playlist candidates. Read at
// most one byte past the requested span, before any content decoding.
func verifyHLSRange(res *http.Response, rg string) (bool, error) {
	if rg == "" || responseContentLength(res) > 0 {
		return true, nil
	}
	var limit int64
	if res.StatusCode == http.StatusPartialContent {
		_, _, limit, _ = parseStreamContentRange(res.Header.Get("Content-Range"))
		if limit > proxyRewriteBodyMaxBytes {
			return false, errProxyRewriteBodyTooLarge
		}
	} else {
		if streamResumeInitialFullRange(rg) {
			return true, nil
		}
		_, end, ok := hotRange(strings.TrimSpace(rg), proxyRewriteBodyMaxBytes)
		if !ok {
			return false, nil
		}
		limit = end + 1
	}
	raw, err := io.ReadAll(io.LimitReader(res.Body, limit+1))
	if err != nil {
		return false, err
	}
	if res.StatusCode == http.StatusPartialContent && int64(len(raw)) != limit {
		return false, errors.New("HLS body length does not match Content-Range")
	}
	replaySplicePrefix(res, raw)
	return int64(len(raw)) <= limit, nil
}

var hlsURIAttribute = regexp.MustCompile(`[:,][ \t]*URI="[^"]*"`)

func rewriteHLS(raw []byte, prefix string, node storage.Node, redirected *url.URL) []byte {
	if !bytes.HasPrefix(raw, []byte("#EXTM3U")) {
		return raw
	}
	base, err := url.Parse(node.Target)
	if err != nil || base.Host == "" {
		return raw
	}
	basePath := strings.TrimRight(base.EscapedPath(), "/")
	rewrite := func(uri string) string {
		if uri == "" || strings.HasPrefix(uri, "//") || strings.HasPrefix(uri, "#") {
			return uri
		}
		rooted := strings.HasPrefix(uri, "/")
		if !rooted && redirected == nil && !httpURLRE.MatchString(uri) {
			return uri // The player's own base is already correct.
		}
		u, err := url.Parse(uri)
		if err != nil || u.User != nil {
			return uri
		}
		if u.IsAbs() && (node.DirectExternal || !httpURLRE.MatchString(uri) || !sameHost(uri, node.Target)) {
			return uri
		}
		relative := !rooted && !u.IsAbs()
		if relative {
			// Use the same base for child playlists, init maps and segments,
			// including query-only references to the final playlist path.
			u = redirected.ResolveReference(u)
		}
		path := u.EscapedPath()
		if path == "" || (!relative && (path == prefix || strings.HasPrefix(path, prefix+"/"))) {
			return uri
		}
		// resolveTargetURL will add the configured upstream mount back.
		if basePath != "" && strings.HasPrefix(path, basePath+"/") {
			path = strings.TrimPrefix(path, basePath)
		}
		suffix := ""
		if i := strings.IndexAny(uri, "?#"); i >= 0 {
			suffix = uri[i:]
		}
		return prefix + path + suffix
	}
	var out strings.Builder
	out.Grow(len(raw))
	for line := range strings.SplitAfterSeq(string(raw), "\n") {
		value := strings.TrimSpace(line)
		switch {
		case strings.HasPrefix(value, "#EXT-X-") && strings.Contains(value, `URI="`):
			line = hlsURIAttribute.ReplaceAllStringFunc(line, func(attr string) string {
				start := strings.IndexByte(attr, '"') + 1
				return attr[:start] + rewrite(attr[start:len(attr)-1]) + `"`
			})
		case value != "" && !strings.HasPrefix(value, "#"):
			if updated := rewrite(value); updated != value {
				line = strings.Replace(line, value, updated, 1)
			}
		}
		out.WriteString(line)
	}
	return []byte(out.String())
}
