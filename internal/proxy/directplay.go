package proxy

import (
	"context"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"sync/atomic"

	"embyproxy/internal/capture"
	"embyproxy/internal/config"
	"embyproxy/internal/storage"
)

// directPlayRedirectTotal counts redirects answered since start-up. Direct plays
// never cross this proxy, so their bytes are missing from the playback traffic
// counters by design; the admin panel shows this number beside those totals.
var directPlayRedirectTotal atomic.Int64

// directPlayPathRE matches the endpoints that hand a client the original file
// rather than a transcoded stream. PlaybackInfo, HLS playlists and segment URLs
// are deliberately excluded: they describe the session, not the payload.
//
// /play/{video,audio,music} and /items/{id}/{download,file} are the URLs Emby
// itself resolves a direct play to, so leaving them out meant a client that
// followed PlaybackInfo straight to /play/video was silently proxied and the
// whole link stayed limited by this proxy.
var directPlayPathRE = regexp.MustCompile(`(?i)(/(videos|audio)/[^/]+/(stream|original)(\.[a-z0-9]{1,5})?|/play/(video|audio|music)(/[^/]+)?|/items/[^/]+/(download|file)|/sync/(video|audio)(/[^/]+)?)$`)

// originalPathRE matches the endpoints that only ever serve the original file.
var originalPathRE = regexp.MustCompile(`(?i)/(videos|audio)/[^/]+/original(\.[a-z0-9]{1,5})?$`)

// effectiveDirectPlay resolves the policy for a node and keeps the legacy
// DirectExternal switch meaningful: nodes configured before this setting existed
// keep answering direct-play requests with the upstream URL.
func effectiveDirectPlay(node storage.Node) string {
	switch node.DirectPlay {
	case storage.DirectPlayRedirect, storage.DirectPlayAuto, storage.DirectPlayProxy, storage.DirectPlaySmart:
		return node.DirectPlay
	}
	return storage.DirectPlayProxy
}

// clientRequestedDirectPlay reports whether the client itself asked for the
// original file rather than a stream the server may transcode. Only an explicit
// Static=true (or the /original endpoint) counts: a bare /stream request is what
// a client sends when it wants the server to decide, and that decision has to
// stay on the proxy so transcoding still works.
func clientRequestedDirectPlay(r *http.Request, path string) bool {
	if r == nil {
		return false
	}
	if r.URL != nil {
		for key, values := range r.URL.Query() {
			if !strings.EqualFold(key, "Static") {
				continue
			}
			for _, value := range values {
				if strings.EqualFold(strings.TrimSpace(value), "true") || strings.TrimSpace(value) == "1" {
					return true
				}
			}
		}
	}
	return originalPathRE.MatchString(strings.ToLower(stripOptionalEmbyPrefix(path)))
}

// directPlayRedirect answers a media request with a redirect to the upstream
// server so the client pulls the bytes itself. That removes the proxy from the
// data path entirely, which is the only way a direct play can use the full link:
// a proxied stream is limited by whatever the smallest socket buffer and the
// slowest hop of the proxy allow.
func (h *Handler) directPlayRedirect(ctx context.Context, r *http.Request, node storage.Node, parsed parsedRoute, targetURL *url.URL, env config.ProxyEnv, reqOrigin string) (*http.Response, bool) {
	if targetURL == nil {
		return nil, false
	}
	policy := effectiveDirectPlay(node)
	if policy != storage.DirectPlayAuto && policy != storage.DirectPlayRedirect {
		return nil, false
	}
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		return nil, false
	}
	path := strings.ToLower(stripOptionalEmbyPrefix(targetURL.Path))
	if strings.HasSuffix(path, ".m3u8") || strings.HasSuffix(path, ".mpd") || !directPlayPathRE.MatchString(path) {
		return nil, false
	}
	if policy == storage.DirectPlayAuto && !clientRequestedDirectPlay(r, targetURL.Path) {
		return nil, false
	}
	location := *targetURL
	if location.Scheme != "http" && location.Scheme != "https" {
		return nil, false
	}
	if location.Host == "" {
		return nil, false
	}
	carryAPIKey(&location, r)

	// With DirectPlaySignedURL the client is sent to a sealed short link on this
	// proxy instead of the upstream origin, so neither the provider host nor the
	// user's token appears in the client's URL history or in any log that sees
	// the redirect.
	redirectTo := location.String()
	signed := false
	if h.signedDirectPlayLinks(ctx) {
		if selfLink, ok := h.directPlaySelfLink(r, node, parsed, redirectTo); ok {
			redirectTo = selfLink
			signed = true
		}
	}

	headers := http.Header{}
	headers.Set("Location", redirectTo)
	headers.Set("Cache-Control", "no-store")
	addCORSHeaders(headers, reqOrigin, env)

	h.noteDirectPlay(ctx, r, node, parsed, "direct-play-redirect", location.String())
	if signed {
		capture.SetMeta(r, map[string]any{"signedDirectPlay": true, "policy": policy})
	}
	directPlayRedirectTotal.Add(1)
	// The redirect carries no bytes, so there is no traffic to account for; this
	// row only records that a direct play was handed to the client, and with
	// which policy.
	h.registerDirectPlayEvent(r, node, "origin")

	return &http.Response{
		StatusCode:    http.StatusFound,
		Status:        "302 Found",
		Header:        headers,
		Body:          io.NopCloser(strings.NewReader("")),
		ContentLength: 0,
		Request:       r,
		Proto:         "HTTP/1.1",
		ProtoMajor:    1,
		ProtoMinor:    1,
	}, true
}

// carryAPIKey copies the client's Emby token into the redirect target. A player
// following a redirect does not resend X-Emby-Token, so without this the
// upstream answers 401 to every direct play.
func carryAPIKey(location *url.URL, r *http.Request) {
	if r == nil || location == nil {
		return
	}
	query := location.Query()
	if query.Get("api_key") != "" || query.Get("ApiKey") != "" {
		return
	}
	token := ""
	if r.URL != nil {
		token = r.URL.Query().Get("api_key")
		if token == "" {
			token = r.URL.Query().Get("ApiKey")
		}
	}
	if token == "" {
		for _, name := range []string{"X-Emby-Token", "X-MediaBrowser-Token"} {
			if value := strings.TrimSpace(r.Header.Get(name)); value != "" {
				token = value
				break
			}
		}
	}
	if token == "" {
		if value := strings.TrimSpace(r.Header.Get("Authorization")); bearerOrTokenRE.MatchString(value) {
			token = strings.TrimSpace(bearerOrTokenRE.ReplaceAllString(value, ""))
		}
	}
	if token == "" {
		return
	}
	query.Set("api_key", token)
	location.RawQuery = query.Encode()
}
