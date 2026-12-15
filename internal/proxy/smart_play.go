package proxy

import (
	"context"
	"net/http"
	"net/url"
	"strings"

	"embyproxy/internal/capture"
	"embyproxy/internal/config"
	"embyproxy/internal/storage"
)

const cloudLinkPath = "/__cloud__"

// Adapter keywords also match paths and query strings. Only an actual DNS
// suffix is meaningful when deciding where to redirect a player.
func isCloud115Host(u *url.URL) bool {
	if u == nil {
		return false
	}
	host := strings.ToLower(u.Hostname())
	for _, domain := range []string{"115.com", "anxia.com", "115cdn.com"} {
		if host == domain || strings.HasSuffix(host, "."+domain) {
			return true
		}
	}
	return false
}

func overLimitNotice(u *url.URL) bool {
	return u != nil && strings.HasSuffix(strings.ToLower(u.Path), "/_gl_notice/over_limit.mp4")
}

func segmentedMedia(u *url.URL) bool {
	path := strings.ToLower(u.Path)
	return strings.HasSuffix(path, ".m3u8") || strings.HasSuffix(path, ".mpd") ||
		strings.HasSuffix(path, ".m4s") || strings.HasSuffix(path, ".ts") ||
		strings.Contains(path, "/hls/") || strings.Contains(path, "/hls1/") || strings.Contains(path, "/dash/")
}

func smartStreamPath(u *url.URL) bool {
	return !segmentedMedia(u) && (directPlayPathRE.MatchString(u.Path) || isSmartStrmPath(u.Path))
}

func cloud115Target(u *url.URL) bool {
	if !isCloud115Host(u) || u.User != nil || u.Path == "" || u.Path == "/" || overLimitNotice(u) || segmentedMedia(u) {
		return false
	}
	if (u.Scheme != "https" || (u.Port() != "" && u.Port() != "443")) && (u.Scheme != "http" || (u.Port() != "" && u.Port() != "80")) {
		return false
	}
	for key := range u.Query() {
		switch strings.ToLower(key) {
		case "api_key", "apikey", "x-emby-token", "x-mediabrowser-token":
			return false
		}
	}
	return true
}

// Follow ordinary redirects on the existing streaming connection pool. Stop
// before fetching a cloud file: do not spend another GET or consume its URL.
func smartStreamClient(base *http.Client) *http.Client {
	return &http.Client{Transport: base.Transport, Timeout: base.Timeout, Jar: base.Jar, CheckRedirect: func(req *http.Request, via []*http.Request) error {
		if err := checkProxyRedirect(req, via); err != nil {
			return err
		}
		if cloud115Target(req.URL) && !strings.EqualFold(req.URL.Hostname(), via[0].URL.Hostname()) {
			restricted := false
			for _, prior := range via {
				restricted = restricted || overLimitNotice(prior.URL)
			}
			if !restricted {
				return http.ErrUseLastResponse
			}
		}
		if !strings.EqualFold(req.URL.Host, via[0].URL.Host) || req.URL.Scheme != via[0].URL.Scheme {
			// Go forwards custom identity headers even across domains.
			clean := http.Header{}
			for _, key := range []string{"Range", "If-Range", "User-Agent", "Accept", "Accept-Encoding"} {
				if v := req.Header.Get(key); v != "" {
					clean.Set(key, v)
				}
			}
			req.Header = clean
		}
		return nil
	}}
}

func (h *Handler) cloudRedirect(ctx context.Context, r *http.Request, node storage.Node, u *url.URL, env config.ProxyEnv, source string) *http.Response {
	headers := http.Header{}
	headers.Set("Location", u.String())
	headers.Set("Cache-Control", "no-store")
	headers.Set("Referrer-Policy", "no-referrer")
	addCORSHeaders(headers, r.Header.Get("Origin"), env)
	SetAccessLogField(ctx, "cloudSource", source)
	capture.SetMeta(r, map[string]any{"mode": "direct", "stage": "cloud115-redirect", "targetUrl": u.Scheme + "://" + u.Hostname()})
	directPlayRedirectTotal.Add(1)
	h.registerDirectPlayEvent(r, node, "cloud115")
	return &http.Response{StatusCode: http.StatusFound, Status: "302 Found", Header: headers, Body: http.NoBody, Request: r, Proto: "HTTP/1.1", ProtoMajor: 1, ProtoMinor: 1}
}

func streamRoute(res *http.Response, target *url.URL) string {
	if overLimitNotice(target) {
		return "restricted"
	}
	for req := res.Request; req != nil; {
		if overLimitNotice(req.URL) {
			return "restricted"
		}
		if req.Response == nil {
			break
		}
		req = req.Response.Request
	}
	return "proxy"
}
