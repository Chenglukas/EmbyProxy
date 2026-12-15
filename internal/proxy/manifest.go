package proxy

import (
	"bytes"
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
	if r.Method != http.MethodGet || len(r.Header.Values("Range")) > 1 || (rg != "" && !streamResumeInitialFullRange(rg)) {
		return false
	}
	if res.StatusCode == http.StatusPartialContent {
		start, end, total, ok := parseStreamContentRange(headers.Get("Content-Range"))
		if rg == "" || !ok || start != 0 || total <= 0 || end != total-1 || len(headers.Values("Content-Range")) != 1 ||
			(res.ContentLength > 0 && res.ContentLength != total) {
			return false
		}
	} else if res.StatusCode != http.StatusOK || headers.Get("Content-Range") != "" {
		return false
	}
	ct, _, _ := strings.Cut(headers.Get("Content-Type"), ";")
	switch strings.ToLower(strings.TrimSpace(ct)) {
	case "application/vnd.apple.mpegurl", "application/x-mpegurl", "audio/mpegurl", "audio/x-mpegurl":
		// A followed CDN redirect has a different root, not the node's.
		return res.Request == nil || res.Request.URL == nil || sameHost(res.Request.URL.String(), target.String())
	}
	return false
}

var hlsURIAttribute = regexp.MustCompile(`[:,][ \t]*URI="[^"]*"`)

func rewriteHLS(raw []byte, prefix string, node storage.Node) []byte {
	if !bytes.HasPrefix(raw, []byte("#EXTM3U")) {
		return raw
	}
	base, err := url.Parse(node.Target)
	if err != nil || base.Host == "" {
		return raw
	}
	basePath := strings.TrimRight(base.EscapedPath(), "/")
	rewrite := func(uri string) string {
		// Relative references already resolve below the proxy route. Keep
		// external URLs verbatim; never mint a proxy link for a playlist host.
		if !strings.HasPrefix(uri, "/") && (node.DirectExternal || !httpURLRE.MatchString(uri)) {
			return uri
		}
		if strings.HasPrefix(uri, "//") {
			return uri
		}
		u, err := url.Parse(uri)
		if err != nil || u.User != nil || (u.IsAbs() && !sameHost(uri, node.Target)) {
			return uri
		}
		path := u.EscapedPath()
		if path == "" || path == prefix || strings.HasPrefix(path, prefix+"/") {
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
