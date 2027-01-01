package proxy

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"embyproxy/internal/config"
	"embyproxy/internal/storage"
)

const (
	apiSWRFreshDefault = 30 * time.Second
	apiSWRStaleDefault = 5 * time.Minute
	apiSWRMaxEntries   = 256
	apiSWRMaxBytes     = 32 << 20
	apiSWRMaxBodyBytes = 2 << 20
)

type apiSWREntry struct {
	Meta       apiSWRMeta
	Status     int
	Header     http.Header
	Body       []byte
	Size       int64
	StoredAt   time.Time
	FreshUntil time.Time
	StaleUntil time.Time
	LastUsed   time.Time
}

type apiSWRMeta struct {
	Node     string
	UserID   string
	Identity string
	Kind     string
}

func (e apiSWREntry) clone() apiSWREntry {
	e.Header = cloneHeader(e.Header)
	return e
}

type apiSWRCache struct {
	mu         sync.Mutex
	entries    map[string]apiSWREntry
	inflight   map[string]bool
	nodeEpoch  map[string]uint64
	totalBytes int64
	now        func() time.Time
	fresh      time.Duration
	stale      time.Duration
}

func apiSWRDurationEnv(name string, fallback time.Duration, max time.Duration) time.Duration {
	raw := strings.TrimSpace(os.Getenv(name))
	if raw == "" {
		return fallback
	}
	seconds, err := strconv.Atoi(raw)
	if err != nil || seconds < 0 {
		return fallback
	}
	d := time.Duration(seconds) * time.Second
	if d > max {
		return max
	}
	return d
}

func newAPISWRCacheFromEnv() *apiSWRCache {
	fresh := apiSWRDurationEnv("PROXY_API_SWR_FRESH_SEC", apiSWRFreshDefault, time.Hour)
	if fresh <= 0 {
		return nil
	}
	if fresh < 5*time.Second {
		fresh = 5 * time.Second
	}
	stale := apiSWRDurationEnv("PROXY_API_SWR_STALE_SEC", apiSWRStaleDefault, 6*time.Hour)
	if stale < fresh {
		stale = fresh
	}
	return &apiSWRCache{
		entries:   map[string]apiSWREntry{},
		inflight:  map[string]bool{},
		nodeEpoch: map[string]uint64{},
		now:       time.Now,
		fresh:     fresh,
		stale:     stale,
	}
}

func (c *apiSWRCache) lookup(key string) (apiSWREntry, string, bool) {
	if c == nil || key == "" {
		return apiSWREntry{}, "miss", false
	}
	now := c.now()
	c.mu.Lock()
	defer c.mu.Unlock()
	entry, ok := c.entries[key]
	if !ok {
		return apiSWREntry{}, "miss", false
	}
	if !now.Before(entry.StaleUntil) {
		c.removeLocked(key)
		return apiSWREntry{}, "miss", false
	}
	entry.LastUsed = now
	c.entries[key] = entry
	if now.Before(entry.FreshUntil) {
		return entry.clone(), "fresh", false
	}
	refresh := !c.inflight[key]
	if refresh {
		c.inflight[key] = true
	}
	return entry.clone(), "stale", refresh
}

func (c *apiSWRCache) removeLocked(key string) {
	if entry, ok := c.entries[key]; ok {
		c.totalBytes -= entry.Size
		delete(c.entries, key)
	}
}

func (c *apiSWRCache) evictLocked() {
	for len(c.entries) > apiSWRMaxEntries || c.totalBytes > apiSWRMaxBytes {
		var oldestKey string
		var oldest time.Time
		for key, entry := range c.entries {
			if oldestKey == "" || entry.LastUsed.Before(oldest) {
				oldestKey, oldest = key, entry.LastUsed
			}
		}
		if oldestKey == "" {
			return
		}
		c.removeLocked(oldestKey)
	}
}

func (c *apiSWRCache) nodeEpochValue(node string) uint64 {
	if c == nil {
		return 0
	}
	node = strings.ToLower(strings.TrimSpace(node))
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.nodeEpoch[node]
}

func (c *apiSWRCache) storeAtEpoch(key string, epoch uint64, meta apiSWRMeta, status int, header http.Header, body []byte) bool {
	if c == nil || key == "" || status != http.StatusOK || len(body) > apiSWRMaxBodyBytes {
		return false
	}
	now := c.now()
	meta.Node = strings.ToLower(strings.TrimSpace(meta.Node))
	headers := cloneHeader(header)
	deleteHeaders(headers,
		"Set-Cookie", "Connection", "Keep-Alive", "Proxy-Authenticate", "Proxy-Authorization",
		"Te", "Trailer", "Transfer-Encoding", "Upgrade", "Content-Length",
	)
	entry := apiSWREntry{
		Meta:       meta,
		Status:     status,
		Header:     headers,
		Body:       append([]byte(nil), body...),
		Size:       int64(len(body)),
		StoredAt:   now,
		FreshUntil: now.Add(c.fresh),
		StaleUntil: now.Add(c.stale),
		LastUsed:   now,
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.nodeEpoch[meta.Node] != epoch {
		// A playback/favorite/played mutation happened while this fetch or
		// refresh was in flight; never repopulate the pre-mutation list.
		return false
	}
	if old, ok := c.entries[key]; ok {
		c.totalBytes -= old.Size
	}
	c.entries[key] = entry
	c.totalBytes += entry.Size
	c.evictLocked()
	return true
}

func (c *apiSWRCache) endRefresh(key string) {
	if c == nil {
		return
	}
	c.mu.Lock()
	delete(c.inflight, key)
	c.mu.Unlock()
}

// invalidate removes cached list entries for one node that match the mutation
// identity/user and kind. Empty kinds means every list kind. The node epoch is
// bumped so any background refresh that started before the mutation cannot
// write stale bytes back after it finishes.
func (c *apiSWRCache) invalidate(node string, meta apiSWRMeta, kinds map[string]bool) int {
	if c == nil {
		return 0
	}
	node = strings.ToLower(strings.TrimSpace(node))
	if meta.Identity == "" && meta.UserID == "" {
		// An unauthenticated/stripped mutation cannot be attributed to a user;
		// do not let it flush or epoch-bump the whole node's cache.
		return 0
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.nodeEpoch == nil {
		c.nodeEpoch = map[string]uint64{}
	}
	c.nodeEpoch[node]++
	removed := 0
	for key, entry := range c.entries {
		if !strings.EqualFold(entry.Meta.Node, node) {
			continue
		}
		if len(kinds) > 0 && !kinds[entry.Meta.Kind] {
			continue
		}
		match := false
		if meta.Identity != "" && entry.Meta.Identity == meta.Identity {
			match = true
		}
		if meta.UserID != "" && entry.Meta.UserID != "" && strings.EqualFold(meta.UserID, entry.Meta.UserID) {
			match = true
		}
		if match {
			c.removeLocked(key)
			removed++
		}
	}
	return removed
}

// eligible limits the cache to the item-list GETs that dominate API latency
// (Latest, Resume, NextUp, Episodes/Seasons and the base Items listing). Detail
// requests and anything carrying Range/conditional/no-cache semantics are not
// cached here.
func (c *apiSWRCache) eligible(r *http.Request, path string) bool {
	if c == nil || r == nil || r.Method != http.MethodGet || len(r.Header.Values("Range")) != 0 {
		return false
	}
	cc := strings.ToLower(strings.Join(r.Header.Values("Cache-Control"), ","))
	if strings.Contains(cc, "no-store") || strings.Contains(cc, "no-cache") {
		return false
	}
	return isAPISWRListPath(path)
}

func isAPISWRListPath(path string) bool {
	p := strings.TrimSuffix(normalizedEmbyAPIPath(path), "/")
	switch {
	case p == "/items", strings.HasSuffix(p, "/items"):
		return true
	case strings.HasSuffix(p, "/items/latest"), strings.HasSuffix(p, "/items/resume"):
		return true
	case strings.HasSuffix(p, "/episodes"), strings.HasSuffix(p, "/seasons"):
		return true
	case p == "/shows/nextup", strings.HasSuffix(p, "/shows/nextup"):
		return true
	default:
		return false
	}
}

func apiSWRKind(path string) string {
	p := strings.TrimSuffix(normalizedEmbyAPIPath(path), "/")
	switch {
	case strings.HasSuffix(p, "/items/latest"):
		return "latest"
	case strings.HasSuffix(p, "/items/resume"):
		return "resume"
	case p == "/shows/nextup" || strings.HasSuffix(p, "/shows/nextup"):
		return "nextup"
	case strings.HasSuffix(p, "/episodes"):
		return "episodes"
	case strings.HasSuffix(p, "/seasons"):
		return "seasons"
	default:
		return "items"
	}
}

func apiSWRUserID(r *http.Request, path string) string {
	p := normalizedEmbyAPIPath(path)
	if strings.HasPrefix(p, "/users/") {
		rest := strings.TrimPrefix(p, "/users/")
		if idx := strings.Index(rest, "/"); idx > 0 {
			id := strings.TrimSpace(rest[:idx])
			if id != "" && !strings.EqualFold(id, "authenticatebyname") {
				return id
			}
		}
	}
	if r != nil && r.URL != nil {
		for _, name := range []string{"UserId", "userId", "userid"} {
			if value := strings.TrimSpace(r.URL.Query().Get(name)); value != "" {
				return value
			}
		}
	}
	return ""
}

// apiSWRIdentity hashes the credential that asked for a list so a mutation
// carrying the same token can invalidate exactly that identity's entries.
func apiSWRIdentity(r *http.Request) string {
	if r == nil {
		return ""
	}
	tokens := map[string]bool{}
	addToken := func(value string) {
		value = strings.TrimSpace(value)
		lower := strings.ToLower(value)
		if idx := strings.Index(lower, "token="); idx >= 0 {
			rest := strings.TrimSpace(value[idx+len("token="):])
			if len(rest) > 0 && rest[0] == '"' {
				if end := strings.Index(rest[1:], `"`); end >= 0 {
					value = rest[1 : end+1]
				}
			} else {
				if end := strings.IndexAny(rest, ", "); end >= 0 {
					rest = rest[:end]
				}
				value = rest
			}
		} else if len(value) >= 7 && strings.EqualFold(value[:7], "bearer ") {
			value = strings.TrimSpace(value[7:])
		} else if len(value) >= 6 && strings.EqualFold(value[:6], "token=") {
			value = strings.Trim(strings.TrimSpace(value[6:]), `"`)
		}
		if value != "" && len(value) <= 512 {
			tokens[value] = true
		}
	}
	for _, name := range []string{"Authorization", "X-Emby-Token", "X-MediaBrowser-Token"} {
		for _, value := range r.Header.Values(name) {
			addToken(value)
		}
	}
	for _, name := range []string{"X-Emby-Authorization", "X-MediaBrowser-Authorization"} {
		for _, value := range r.Header.Values(name) {
			addToken(value)
		}
	}
	if r.URL != nil {
		for _, name := range []string{"api_key", "ApiKey", "apiKey", "X-Emby-Token", "x-emby-token"} {
			if value := r.URL.Query().Get(name); value != "" {
				addToken(value)
			}
		}
	}
	hash := sha256.New()
	authFound := len(tokens) > 0
	if authFound {
		list := make([]string, 0, len(tokens))
		for token := range tokens {
			list = append(list, token)
		}
		sort.Strings(list)
		for _, token := range list {
			fmt.Fprintf(hash, "token:%s\x00", token)
		}
	}
	if !authFound {
		for _, name := range []string{"X-Emby-Device-Id", "X-MediaBrowser-Device-Id"} {
			if value := strings.TrimSpace(r.Header.Get(name)); value != "" {
				authFound = true
				fmt.Fprintf(hash, "device:%s\x00", value)
			}
		}
	}
	if !authFound {
		return ""
	}
	return hex.EncodeToString(hash.Sum(nil))
}

func apiSWRMetaForRequest(r *http.Request, nodeName, path string) apiSWRMeta {
	return apiSWRMeta{
		Node:     strings.ToLower(strings.TrimSpace(nodeName)),
		UserID:   apiSWRUserID(r, path),
		Identity: apiSWRIdentity(r),
		Kind:     apiSWRKind(path),
	}
}

// maybeInvalidateSWRForMutation clears cached lists after mutations that can
// change them: playback lifecycle/progress, favorites, played state and user
// item updates. Progress only affects Resume/NextUp; stop/start and favourites
// invalidate every list kind for that identity/user.
func (h *Handler) maybeInvalidateSWRForMutation(r *http.Request, nodeName, targetPath string) {
	if h == nil || h.swr == nil || r == nil {
		return
	}
	if r.Method == http.MethodGet || r.Method == http.MethodHead || r.Method == http.MethodOptions {
		return
	}
	meta := apiSWRMetaForRequest(r, nodeName, targetPath)
	h.invalidateSWRForMeta(meta, r.Method, targetPath)
}

// invalidateSWRForMeta applies the invalidation rules using identity metadata
// captured from the original inbound request. Async workers use this because
// their outbound headers/URL may already be rewritten for an impersonated node,
// while cache entries are keyed by the inbound identity.
func (h *Handler) invalidateSWRForMeta(meta apiSWRMeta, method, targetPath string) {
	if h == nil || h.swr == nil {
		return
	}
	method = strings.ToUpper(strings.TrimSpace(method))
	if method == "" || method == http.MethodGet || method == http.MethodHead || method == http.MethodOptions {
		return
	}
	p := strings.TrimSuffix(normalizedEmbyAPIPath(targetPath), "/")
	meta.Node = strings.ToLower(strings.TrimSpace(meta.Node))
	var kinds map[string]bool
	matched := false
	switch {
	case strings.Contains(p, "/sessions/playing"):
		matched = true
		kinds = map[string]bool{"resume": true, "nextup": true}
		if !strings.HasSuffix(p, "/progress") {
			kinds["latest"], kinds["items"], kinds["episodes"], kinds["seasons"] = true, true, true, true
		}
	case strings.Contains(p, "/favoriteitems"), strings.Contains(p, "/playeditems"), strings.Contains(p, "/userdata"):
		matched = true
		kinds = nil
	case strings.HasPrefix(p, "/users/"):
		parts := strings.Split(strings.Trim(p, "/"), "/")
		// POST /Users/{id}/Items/{item}/PlaybackInfo is a read-only playback
		// negotiation despite its method. Only an actual item deletion is a
		// mutation here; favorite/played/userdata endpoints are matched above.
		if len(parts) >= 4 && parts[2] == "items" && method == http.MethodDelete {
			matched = true
			kinds = nil
		}
	}
	if !matched {
		return
	}
	removed := h.swr.invalidate(meta.Node, meta, kinds)
	if removed > 0 {
		h.log.Debug("proxy", "api swr entries invalidated", map[string]any{
			"event": "apiSWRInvalidated", "node": meta.Node, "kind": meta.Kind, "removed": removed,
		})
	}
}

func apiSWRKey(r *http.Request, nodeName string, target *url.URL, outbound http.Header) string {
	if r == nil || target == nil {
		return ""
	}
	hash := sha256.New()
	inboundURI := ""
	if r.URL != nil {
		inboundURI = r.URL.RequestURI()
	}
	// The original URI is part of the key because impersonation rewrites can
	// move a query token out of targetURL into the outbound headers. Without
	// it, two users authenticating only by different query tokens could hash
	// to the same cache key after the rewrite.
	fmt.Fprintf(hash, "%s\x00%s\x00%s\x00%s\x00%s\x00", r.Method, r.Host, inboundURI, strings.ToLower(strings.TrimSpace(nodeName)), target.String())
	for _, source := range []http.Header{r.Header, outbound} {
		headers := cloneHeader(source)
		deleteHeaders(headers,
			"Connection", "Keep-Alive", "Proxy-Connection", "Proxy-Authenticate", "Proxy-Authorization",
			"Te", "Trailer", "Transfer-Encoding", "Upgrade", "Content-Length", "Range",
			"If-Range", "If-Match", "If-None-Match", "If-Modified-Since", "If-Unmodified-Since",
			"Cache-Control", "Pragma",
		)
		_ = headers.Write(hash)
		hash.Write([]byte{0})
	}
	return hex.EncodeToString(hash.Sum(nil))
}

func apiSWREntryResponse(entry apiSWREntry) *http.Response {
	headers := cloneHeader(entry.Header)
	headers.Set("Content-Length", strconv.Itoa(len(entry.Body)))
	res := bytesResponse(entry.Status, entry.Body, headers)
	res.ContentLength = int64(len(entry.Body))
	return res
}

type multiReadCloser struct {
	io.Reader
	io.Closer
}

func jsonResponseIsCacheable(res *http.Response) bool {
	return res != nil && res.StatusCode == http.StatusOK &&
		strings.Contains(strings.ToLower(res.Header.Get("Content-Type")), "application/json")
}

func (h *Handler) serveGeneralSWR(ctx context.Context, r *http.Request, node storage.Node, parsed parsedRoute, targetURL, base *url.URL, headers http.Header, env config.ProxyEnv, reqOrigin string) (*http.Response, error) {
	key := apiSWRKey(r, node.Name, targetURL, headers)
	meta := apiSWRMetaForRequest(r, node.Name, parsed.Path)
	if entry, state, refresh := h.swr.lookup(key); state != "miss" {
		SetAccessLogField(ctx, "apiCache", state)
		if refresh {
			SetAccessLogField(ctx, "apiCacheRefresh", "scheduled")
			h.refreshAPISWRAsync(key, h.swr.nodeEpochValue(node.Name), meta, r, node, parsed, targetURL, base, headers, env, reqOrigin)
		}
		return apiSWREntryResponse(entry), nil
	}
	SetAccessLogField(ctx, "apiCache", "miss")
	epoch := h.swr.nodeEpochValue(node.Name)
	res, err := h.doFetch(ctx, h.noRedirectClient, targetURL, r.Method, headers, nil)
	if err != nil {
		return nil, err
	}
	out, err := h.finishGeneralResponse(ctx, r, res, node, parsed, targetURL, base, headers, env, reqOrigin, false, false, false)
	if err != nil {
		return nil, err
	}
	if !jsonResponseIsCacheable(out) || out.ContentLength > apiSWRMaxBodyBytes {
		return h.maybePrefetchImages(ctx, r, node, parsed, targetURL, headers, out)
	}
	raw, readErr := io.ReadAll(io.LimitReader(out.Body, apiSWRMaxBodyBytes+1))
	if readErr != nil {
		_ = out.Body.Close()
		return nil, readErr
	}
	if len(raw) > apiSWRMaxBodyBytes {
		// Body was larger than the cache budget: pass through the already read
		// prefix followed by the untouched remainder.
		rest := out.Body
		out.Body = &multiReadCloser{Reader: io.MultiReader(bytes.NewReader(raw), rest), Closer: rest}
		return out, nil
	}
	_ = out.Body.Close()
	stored := h.swr.storeAtEpoch(key, epoch, meta, out.StatusCode, out.Header, raw)
	if !stored {
		SetAccessLogField(ctx, "apiCacheStore", "discarded-invalidated")
	}
	rebuilt := bytesResponse(out.StatusCode, raw, out.Header)
	rebuilt.ContentLength = int64(len(raw))
	rebuilt.Request = out.Request
	return h.maybePrefetchImages(ctx, r, node, parsed, targetURL, headers, rebuilt)
}

func (h *Handler) refreshAPISWRAsync(key string, epoch uint64, meta apiSWRMeta, r *http.Request, node storage.Node, parsed parsedRoute, targetURL, base *url.URL, headers http.Header, env config.ProxyEnv, reqOrigin string) {
	if h == nil || h.swr == nil {
		return
	}
	clone := r.Clone(context.Background())
	parsedCopy := parsed
	parsedCopy.URL = clone.URL
	targetCopy := *targetURL
	baseCopy := *base
	headersCopy := cloneHeader(headers)
	nodeCopy := node
	h.swrRefreshWG.Add(1)
	go func() {
		defer h.swrRefreshWG.Done()
		defer h.swr.endRefresh(key)
		ctx, cancel := context.WithTimeout(context.Background(), h.targetTimeout()+5*time.Second)
		defer cancel()
		res, err := h.doFetch(ctx, h.noRedirectClient, &targetCopy, http.MethodGet, headersCopy, nil)
		if err != nil {
			h.log.Debug("proxy", "api swr refresh failed", map[string]any{"event": "apiSWRRefreshFailed", "node": nodeCopy.Name, "error": err.Error()})
			return
		}
		out, err := h.finishGeneralResponse(ctx, clone, res, nodeCopy, parsedCopy, &targetCopy, &baseCopy, headersCopy, env, reqOrigin, false, false, false)
		if err != nil {
			h.log.Debug("proxy", "api swr refresh rewrite failed", map[string]any{"event": "apiSWRRefreshFailed", "node": nodeCopy.Name, "error": err.Error()})
			return
		}
		defer out.Body.Close()
		if !jsonResponseIsCacheable(out) || out.ContentLength > apiSWRMaxBodyBytes {
			return
		}
		raw, readErr := io.ReadAll(io.LimitReader(out.Body, apiSWRMaxBodyBytes+1))
		if readErr != nil || len(raw) > apiSWRMaxBodyBytes {
			return
		}
		if !h.swr.storeAtEpoch(key, epoch, meta, out.StatusCode, out.Header, raw) {
			h.log.Debug("proxy", "api swr refresh discarded after invalidation", map[string]any{"event": "apiSWRRefreshDiscarded", "node": nodeCopy.Name})
			return
		}
		h.log.Debug("proxy", "api swr refreshed", map[string]any{"event": "apiSWRRefreshed", "node": nodeCopy.Name, "bytes": len(raw)})
		rebuilt := bytesResponse(out.StatusCode, raw, out.Header)
		rebuilt.ContentLength = int64(len(raw))
		_, _ = h.maybePrefetchImages(ctx, clone, nodeCopy, parsedCopy, &targetCopy, headersCopy, rebuilt)
	}()
}
