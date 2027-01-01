// Package upstream talks to one upstream Emby server with the same identity the
// proxy presents to it: the impersonated client profile, the shared device ID
// (so the keepalive account looks like every other client of this node), any
// extra headers the operator configured, and the account's own token.
//
// Two callers depend on it:
//   - the keepalive engine, which logs in, plays, checks in, and then asks the
//     upstream "did you record that playback?" — the only honest answer to
//     "is my play-time based keepalive actually working?";
//   - the report/summary code, which reads what the account has really played so
//     Telegram can show media names instead of traffic counters.
package upstream

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"embyproxy/internal/identity"
	"embyproxy/internal/storage"

	"github.com/tidwall/gjson"
)

const (
	// DefaultUserAgent mirrors a real Emby client so upstream rate limits and
	// "same client" heuristics treat these requests like a normal session.
	DefaultUserAgent = "Emby/4.8.0 (Windows; 10.0) Emby Web/4.8.0"

	// keepaliveDeviceSource is the pseudo source device used when a node does not
	// share one identity across clients: the derivation then yields one stable
	// device per profile instead of a fresh one on every run.
	keepaliveDeviceSource = "embyproxy-keepalive"

	// maxResponseBytes bounds how much of a response is held in memory.
	maxResponseBytes = 8 << 20

	defaultTimeout = 20 * time.Second
)

// Session is what a successful AuthenticateByName yields.
type Session struct {
	Token      string
	UserID     string
	UserName   string
	ServerName string
	DeviceID   string
}

// Client is one upstream endpoint plus the identity to reach it with.
type Client struct {
	node   storage.Node
	target string
	ids    *identity.Manager
	http   *http.Client
	extra  map[string]string
}

// New builds a client for node. ids may be nil (no impersonation is possible
// then); hc may be nil for the production timeout.
func New(node storage.Node, ids *identity.Manager, hc *http.Client) *Client {
	if hc == nil {
		hc = &http.Client{Timeout: defaultTimeout}
	}
	return &Client{
		node:   node,
		target: firstTarget(node.Target),
		ids:    ids,
		http:   hc,
		extra:  map[string]string{},
	}
}

// firstTarget returns the first non-empty line of a node target without a
// trailing slash.
func firstTarget(target string) string {
	for _, line := range strings.Split(target, "\n") {
		line = strings.TrimSpace(line)
		if line != "" {
			return strings.TrimRight(line, "/")
		}
	}
	return ""
}

// Target is the normalized upstream base URL ("" when the node has none).
func (c *Client) Target() string { return c.target }

// Node returns the node this client was built for.
func (c *Client) Node() storage.Node { return c.node }

// SetHeaders adds request headers (name → value). The identity headers a real
// client sends are set by the client itself and are not affected.
func (c *Client) SetHeaders(headers map[string]string) {
	for name, value := range headers {
		name = strings.TrimSpace(name)
		if name == "" {
			continue
		}
		c.extra[name] = strings.TrimSpace(value)
	}
}

// isProtectedIdentityHeader reports whether name is one of the headers that
// carry the impersonated client / shared-device identity and must never be
// overridden by operator-configured extra headers.
func isProtectedIdentityHeader(name string) bool {
	switch strings.ToLower(strings.TrimSpace(name)) {
	case "accept", "user-agent", "x-emby-authorization", "x-emby-token", "content-type":
		return true
	}
	return false
}

// Identity is the impersonated identity for this node. It is the same snapshot
// the proxy uses, which is what makes "all clients share one DeviceId" true for
// keepalive traffic as well:
//
//   - SharedDeviceIdentity: the persisted per-profile ID, identical for every
//     client of the node (the passed source device is ignored by ResolveShared);
//   - otherwise: an ID derived from a fixed pseudo source, so the keepalive
//     presents one stable device across runs;
//   - impersonation off: no snapshot at all and the legacy static header stays.
func (c *Client) Identity() identity.Snapshot {
	if c.ids == nil || !c.node.Impersonate {
		return identity.Snapshot{}
	}
	if c.node.SharedDeviceIdentity {
		return c.ids.ResolveShared(c.node.ImpersonateProfile, keepaliveDeviceSource)
	}
	return c.ids.Resolve(c.node.ImpersonateProfile, keepaliveDeviceSource)
}

// authHeader is the X-Emby-Authorization value: the legacy static header when
// nothing is impersonated, otherwise the profile's own format carrying the
// shared device ID.
func (c *Client) authHeader(snap identity.Snapshot) string {
	seed := legacyAuthHeader(c.node.Name)
	if snap.DeviceID == "" {
		return seed
	}
	return identity.RewriteMediaBrowserAuthorization(seed, snap)
}

// legacyAuthHeader is the header this engine has always sent; it is also the
// seed the impersonation rewrites, so an impersonated node keeps the exact
// upstream-visible shape of its profile.
func legacyAuthHeader(nodeName string) string {
	device := strings.ToLower(strings.TrimSpace(nodeName))
	var b strings.Builder
	b.WriteString(`MediaBrowser Client="EmbyProxy", Device="Keepalive", DeviceId="keepalive-`)
	b.WriteString(device)
	b.WriteString(`", Version="1.0"`)
	return b.String()
}

// Request performs one upstream call and returns status plus a bounded body.
func (c *Client) Request(ctx context.Context, method, path string, query url.Values, token string, body []byte, contentType string) (int, []byte, error) {
	if c.target == "" {
		return 0, nil, errors.New("节点未配置上游地址")
	}
	endpoint := c.target + path
	if len(query) > 0 {
		endpoint += "?" + query.Encode()
	}
	var reader io.Reader
	if len(body) > 0 {
		reader = bytes.NewReader(body)
	}
	req, err := http.NewRequestWithContext(ctx, method, endpoint, reader)
	if err != nil {
		return 0, nil, err
	}
	snap := c.Identity()
	headers := req.Header
	// Operator-configured headers go on first so they can never replace the
	// impersonated client / shared-device identity this client is defined to
	// present (Accept, User-Agent, X-Emby-Authorization, X-Emby-Token,
	// Content-Type always win).
	for name, value := range c.extra {
		if isProtectedIdentityHeader(name) {
			continue
		}
		if strings.EqualFold(name, "Host") {
			// net/http reads the Host header from req.Host, not req.Header.
			req.Host = value
			continue
		}
		headers.Set(name, value)
	}
	headers.Set("Accept", "application/json")
	ua := strings.TrimSpace(snap.UserAgent)
	if ua == "" {
		ua = DefaultUserAgent
	}
	headers.Set("User-Agent", ua)
	headers.Set("X-Emby-Authorization", c.authHeader(snap))
	if token != "" {
		headers.Set("X-Emby-Token", token)
	}
	if len(body) > 0 && contentType != "" {
		headers.Set("Content-Type", contentType)
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close()
	payload, readErr := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes+1))
	if readErr != nil {
		return resp.StatusCode, payload, readErr
	}
	if len(payload) > maxResponseBytes {
		return resp.StatusCode, payload[:maxResponseBytes], errors.New("上游响应超过 8MB 上限")
	}
	return resp.StatusCode, payload, nil
}

// Authenticate performs POST /Users/AuthenticateByName and returns the session.
func (c *Client) Authenticate(ctx context.Context, user, pass string) (Session, int, []byte, error) {
	body, err := jsonBody(map[string]string{"Username": user, "Pw": pass})
	if err != nil {
		return Session{}, 0, nil, err
	}
	code, payload, err := c.Request(ctx, http.MethodPost, "/Users/AuthenticateByName", nil, "", body, "application/json")
	if err != nil {
		return Session{}, code, payload, err
	}
	if code < 200 || code > 299 {
		return Session{}, code, payload, nil
	}
	sess := Session{
		Token:      strings.TrimSpace(gjson.GetBytes(payload, "AccessToken").String()),
		UserID:     strings.TrimSpace(gjson.GetBytes(payload, "User.Id").String()),
		UserName:   strings.TrimSpace(gjson.GetBytes(payload, "User.Name").String()),
		ServerName: strings.TrimSpace(gjson.GetBytes(payload, "ServerName").String()),
		DeviceID:   c.Identity().DeviceID,
	}
	if sess.Token == "" {
		return Session{}, code, payload, errors.New("登录响应缺少 AccessToken")
	}
	if sess.UserName == "" {
		sess.UserName = strings.TrimSpace(c.node.KeepaliveUser)
	}
	return sess, code, payload, nil
}

// LogoutSession best-effort revokes a session token created by Authenticate.
// Periodic keepalive/report logins otherwise accumulate dead sessions on the
// upstream server. The caller keeps its own result; logout failures never mask
// a successful login/playback.
func (c *Client) LogoutSession(ctx context.Context, token string) {
	token = strings.TrimSpace(token)
	if c == nil || token == "" {
		return
	}
	logoutCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	_, _, _ = c.Request(logoutCtx, http.MethodPost, "/Sessions/Logout", nil, token, nil, "")
}

// UserItemsPath is the user-scoped item listing on a stock Emby.
func UserItemsPath(userID string) string {
	if strings.TrimSpace(userID) == "" {
		return "/Items"
	}
	return "/Users/" + url.PathEscape(userID) + "/Items"
}

// Do implements a small helper for the common "send and expect 2xx" call.
func (c *Client) Do(ctx context.Context, method, path string, query url.Values, token string, body []byte, contentType string) (int, []byte, error) {
	return c.Request(ctx, method, path, query, token, body, contentType)
}
