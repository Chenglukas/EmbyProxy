package proxy

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"embyproxy/internal/auth"
	"embyproxy/internal/capture"
	"embyproxy/internal/config"
	"embyproxy/internal/logging"
	"embyproxy/internal/storage"
)

// Short-lived self-hosted links for direct play.
//
// A plain 302 to direct play hands the client two things at once: the upstream
// origin URL (which reveals the provider's real host) and the user's Emby token
// in the query string. Anyone who sees the redirect — a shared screenshot, a
// browser history entry, a proxy log — can replay that token against the
// upstream directly.
//
// With DirectPlaySignedURL the 302 points at this proxy instead:
//
//	https://<proxy>/<node>/<secret>/__dp__/<token>
//
// and the token is an AES-GCM sealed "target\nexpiry" blob, so the upstream
// origin is only visible to the server that decrypts it. The hop costs one
// extra round trip per playback start; the file bytes still come straight from
// the upstream to the client.
const (
	directPlayLinkPath = "/__dp__"
	// directPlayLinkTTL is deliberately short: a direct play starts within
	// seconds of the API call that produced this URL, and a short window keeps
	// the sealed upstream address from outliving the session that asked for it.
	directPlayLinkTTL = 5 * time.Minute
	// directPlayLinkSkew tolerates small clock differences on the expiry check.
	directPlayLinkSkew = 30 * time.Second
)

var errDirectPlayLinkInvalid = errors.New("direct play link invalid")

// directPlaySealKey derives an AES-256 key from the raw-link signing key so the
// sealed links rotate together with the admin token, and stay unrelated to any
// other signature this proxy produces.
func (h *Handler) directPlaySealKey() []byte {
	base := h.rawSigningKey()
	sum := sha256.Sum256(append([]byte("embyproxy/direct-play/"), base...))
	return sum[:]
}

// sealDirectPlayTarget encrypts target with its expiry into a URL-safe token.
func (h *Handler) sealDirectPlayTarget(target string) (string, error) {
	target = strings.TrimSpace(target)
	if target == "" {
		return "", errDirectPlayLinkInvalid
	}
	block, err := aes.NewCipher(h.directPlaySealKey())
	if err != nil {
		return "", err
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return "", err
	}
	nonce := make([]byte, gcm.NonceSize())
	if _, err := rand.Read(nonce); err != nil {
		return "", err
	}
	plain := target + "\n" + strconv.FormatInt(time.Now().Add(directPlayLinkTTL).UnixMilli(), 10)
	sealed := gcm.Seal(nonce, nonce, []byte(plain), nil)
	return base64.RawURLEncoding.EncodeToString(sealed), nil
}

// openDirectPlayTarget decrypts a token and returns the target URL it carries.
// Any failure — bad base64, bad tag, expired payload — is reported the same way
// so the endpoint cannot be used as an oracle.
func (h *Handler) openDirectPlayTarget(token string) (string, error) {
	token = strings.TrimSpace(token)
	if token == "" || len(token) > 4096 {
		return "", errDirectPlayLinkInvalid
	}
	raw, err := base64.RawURLEncoding.DecodeString(token)
	if err != nil {
		return "", errDirectPlayLinkInvalid
	}
	block, err := aes.NewCipher(h.directPlaySealKey())
	if err != nil {
		return "", errDirectPlayLinkInvalid
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return "", errDirectPlayLinkInvalid
	}
	if len(raw) < gcm.NonceSize() {
		return "", errDirectPlayLinkInvalid
	}
	plain, err := gcm.Open(nil, raw[:gcm.NonceSize()], raw[gcm.NonceSize():], nil)
	if err != nil {
		return "", errDirectPlayLinkInvalid
	}
	parts := strings.SplitN(string(plain), "\n", 2)
	if len(parts) != 2 {
		return "", errDirectPlayLinkInvalid
	}
	expiresAt, err := strconv.ParseInt(strings.TrimSpace(parts[1]), 10, 64)
	if err != nil {
		return "", errDirectPlayLinkInvalid
	}
	if time.Now().Add(-directPlayLinkSkew).UnixMilli() > expiresAt {
		return "", errDirectPlayLinkInvalid
	}
	return strings.TrimSpace(parts[0]), nil
}

// signedDirectPlayLinks reports whether 302s should go through the sealed short
// link instead of exposing the upstream URL.
func (h *Handler) signedDirectPlayLinks(ctx context.Context) bool {
	if h == nil {
		return false
	}
	return h.systemConfig(ctx).DirectPlaySignedURL
}

// directPlayLinksEnabled is the read used by the admin surface; it exists so the
// UI can report the effective mode without importing the handler.
func (h *Handler) directPlayLinksEnabled(ctx context.Context) bool {
	return h.signedDirectPlayLinks(ctx)
}

// requestSelfOrigin reconstructs the origin the client used to reach this proxy,
// which is what a redirect Location must point at. X-Forwarded-Proto is honoured
// because the proxy is normally deployed behind TLS termination.
func requestSelfOrigin(r *http.Request) string {
	scheme := "http"
	if r != nil {
		if r.TLS != nil {
			scheme = "https"
		}
		if forwarded := strings.TrimSpace(strings.Split(r.Header.Get("X-Forwarded-Proto"), ",")[0]); forwarded != "" {
			scheme = strings.ToLower(forwarded)
		}
	}
	host := "localhost"
	if r != nil && strings.TrimSpace(r.Host) != "" {
		host = r.Host
	}
	return scheme + "://" + host
}

// directPlaySelfLink builds the sealed short link for a resolved upstream URL.
func (h *Handler) directPlaySelfLink(r *http.Request, node storage.Node, parsed parsedRoute, target string) (string, bool) {
	token, err := h.sealDirectPlayTarget(target)
	if err != nil {
		return "", false
	}
	return requestSelfOrigin(r) + routePrefix(parsed.Name, node.Secret) + directPlayLinkPath + "/" + token, true
}

// handleDirectPlaySignedLink resolves /__dp__/<token> back to an upstream URL
// and answers with the redirect the client was meant to receive.
func (h *Handler) handleDirectPlaySignedLink(ctx context.Context, r *http.Request, node storage.Node, parsed parsedRoute, token string, env config.ProxyEnv, reqOrigin string) (*http.Response, error) {
	target, err := h.openDirectPlayTarget(token)
	if err != nil {
		capture.SetMeta(r, map[string]any{"mode": "direct", "node": parsed.Name, "stage": "direct-play-link-invalid"})
		return textResponse(http.StatusGone, "Link expired or invalid", nil), nil
	}
	location, err := url.Parse(target)
	if err != nil || (location.Scheme != "http" && location.Scheme != "https") || location.Host == "" {
		capture.SetMeta(r, map[string]any{"mode": "direct", "node": parsed.Name, "stage": "direct-play-link-bad-target"})
		return textResponse(http.StatusBadRequest, "Bad link target", nil), nil
	}
	// Defence in depth: the token is authenticated, but a node's target list can
	// change between sealing and redemption.
	if !h.rawHostAllowedFor(ctx, node, location, env, false) {
		capture.SetMeta(r, map[string]any{"mode": "direct", "node": parsed.Name, "stage": "direct-play-link-forbidden", "targetUrl": location.String()})
		return localForbiddenResponse("direct-play-link", location.String()), nil
	}

	headers := http.Header{}
	headers.Set("Location", location.String())
	headers.Set("Cache-Control", "no-store")
	addCORSHeaders(headers, reqOrigin, env)

	h.noteDirectPlay(ctx, r, node, parsed, "direct-play-link", location.String())
	directPlayRedirectTotal.Add(1)
	h.registerDirectPlayEvent(r, node, "origin")

	return &http.Response{
		StatusCode:    http.StatusFound,
		Status:        "302 Found",
		Header:        headers,
		Body:          http.NoBody,
		ContentLength: 0,
		Request:       r,
		Proto:         "HTTP/1.1",
		ProtoMajor:    1,
		ProtoMinor:    1,
	}, nil
}

// noteDirectPlay records the redirect in the access log and the capture buffer.
func (h *Handler) noteDirectPlay(ctx context.Context, r *http.Request, node storage.Node, parsed parsedRoute, stage, target string) {
	if h == nil {
		return
	}
	capture.SetMeta(r, map[string]any{
		"mode":      "direct",
		"node":      parsed.Name,
		"stage":     stage,
		"targetUrl": target,
	})
	if h.log != nil {
		h.log.Info("proxy", "direct play redirect", withAccessLogFields(ctx, map[string]any{
			"event":  "directPlayRedirect",
			"node":   parsed.Name,
			"stage":  stage,
			"target": logging.FormatTarget(target),
		}))
	}
}

// registerDirectPlayEvent writes one lightweight playback row for a redirect.
//
// The bytes never cross this proxy, so play_stats' byte counters legitimately
// stay at zero for direct plays. Without a row at all the panel showed nothing,
// which read as "direct play is broken". The row is metadata only: no bytes, no
// duration, mode "direct".
func (h *Handler) registerDirectPlayEvent(r *http.Request, node storage.Node, route string) {
	if h == nil || h.store == nil || r == nil {
		return
	}
	uri := r.URL.RequestURI()
	if route == "cloud115" {
		uri = r.URL.Path
	}
	in := storage.PlaybackInput{
		Node:       node,
		RequestIP:  auth.ClientIP(r, h.trustsProxy(r.Context())),
		Headers:    r.Header,
		Status:     http.StatusFound,
		IsPlayback: true,
		Mode:       "direct",
		Route:      route,
		RequestURL: uri,
		Method:     r.Method,
		OccurredAt: playbackRequestOccurredAt(r.Context()),
	}
	h.registerPlayback(r, in)
}

// DirectPlayRedirectCount reports how many direct plays this process answered
// with a redirect. Those playbacks never touch the traffic counters, so the
// panel shows this number next to the byte totals to explain the difference.
func DirectPlayRedirectCount() int64 {
	return directPlayRedirectTotal.Load()
}
