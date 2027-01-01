package proxy

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"embyproxy/internal/config"
	"embyproxy/internal/storage"
)

const (
	imageCacheDirName             = "image-cache"
	imageCacheTTLDaysLimit        = 365
	imageCacheMaxMBLimit          = 1 << 20 // 1 TiB expressed in MB
	imageCacheClientTTLDaysLimit  = 365
	imageCacheMetaCacheTTL        = time.Minute
	imageCacheMetaCacheMaxItems   = 4096
	imageCacheEvictTargetRatio    = 0.9
	imageCacheTouchInterval       = 10 * time.Minute
	imageCacheDefaultClientMaxAge = 60 // seconds, used when the disk cache is off
	imageCacheNegativeTTL404      = 2 * time.Minute
	imageCacheNegativeTTL5xx      = 30 * time.Second
	imageCacheSourceRequest       = "request"
	imageCacheSourcePrefetch      = "prefetch"
)

var imageCacheIgnoredQueryParams = map[string]bool{
	"api_key":                       true,
	"authorization":                 true,
	"x-authorization":               true,
	"x-emby-authorization":          true,
	"x-mediabrowser-authorization":  true,
	"x-emby-token":                  true,
	"x-mediabrowser-token":          true,
	"x-emby-client":                 true,
	"x-mediabrowser-client":         true,
	"x-emby-client-version":         true,
	"x-mediabrowser-client-version": true,
	"x-emby-device-id":              true,
	"x-mediabrowser-device-id":      true,
	"x-emby-device-name":            true,
	"x-mediabrowser-device-name":    true,
	"x-emby-language":               true,
	"x-mediabrowser-language":       true,
	// Only unambiguous device/session identifiers are dropped. Anything that
	// might select a different representation (user, version, "t", ...) stays
	// in the key so two different images can never collapse into one entry.
	"device_id":       true,
	"deviceid":        true,
	"session_id":      true,
	"sessionid":       true,
	"play_session_id": true,
	"playsessionid":   true,
	// Cache-busters some clients append per render or per retry.
	"_":           true,
	"ts":          true,
	"timestamp":   true,
	"cb":          true,
	"cachebuster": true,
	"cache_bust":  true,
	"rand":        true,
	"random":      true,
}

// imageCacheVariantParams are the render options that used to split one poster
// into a separate entry per requested size. Emby clients ask for the same cover
// at a dozen widths (list thumbnail, detail header, backdrop), so keying on them
// multiplied both the upstream load and the disk usage.
var imageCacheVariantParams = map[string]bool{
	"maxwidth":    true,
	"maxheight":   true,
	"width":       true,
	"height":      true,
	"quality":     true,
	"fixedwidth":  true,
	"fixedheight": true,
}

// imageCacheOptions is everything the cache instance needs from SystemConfig.
// It is compared on every request to decide whether the running instance still
// matches the saved configuration.
type imageCacheOptions struct {
	ClientTTL     time.Duration
	MaxBytes      int64
	UnifyVariants bool
	RequireToken  bool
}

func (o imageCacheOptions) clientCacheControl() string {
	if o.ClientTTL <= 0 {
		return ""
	}
	seconds := int64(o.ClientTTL.Seconds())
	if seconds <= 0 {
		return ""
	}
	value := "public, max-age=" + strconv.FormatInt(seconds, 10) +
		", s-maxage=" + strconv.FormatInt(seconds, 10)
	// immutable tells the browser not to revalidate even on an explicit reload.
	// Safe here because the key carries the item id and the image tag.
	return value + ", immutable"
}

type imageDiskCache struct {
	dir  string
	ttl  time.Duration
	opts imageCacheOptions
	now  func() time.Time

	cleanupMu   sync.Mutex
	lastCleanup time.Time

	fillMu sync.Mutex
	fills  map[string]*imageCacheFill

	metaMu    sync.RWMutex
	metaCache map[string]imageMetaCacheEntry

	indexMu     sync.Mutex
	index       map[string]imageIndexEntry
	indexBytes  int64
	indexLoaded bool

	hits        atomic.Int64
	misses      atomic.Int64
	negativeHit atomic.Int64
	prefetchHit atomic.Int64
	prefetchNew atomic.Int64
	coalesced   atomic.Int64
	stores      atomic.Int64
	servedBytes atomic.Int64
	evicted     atomic.Int64
	evictedByte atomic.Int64
	rejects     atomic.Int64
}

type imageIndexEntry struct {
	size      int64
	atime     int64
	touchedAt int64 // wall clock of the last mtime touch, process local
}

type ImageCacheStats struct {
	Enabled  bool   `json:"enabled"`
	Dir      string `json:"dir"`
	Bytes    int64  `json:"bytes"`
	Files    int    `json:"files"`
	Entries  int    `json:"entries"`
	MaxBytes int64  `json:"maxBytes"`
	Hits     int64  `json:"hits"`
	Misses   int64  `json:"misses"`
	// PositiveHits/NegativeHits split real image bodies from cached 404/5xx
	// statuses. HitRate keeps the historical all-hit denominator for
	// compatibility; PositiveHitRate is the honest image-cache hit rate.
	PositiveHits    int64   `json:"positiveHits"`
	NegativeHits    int64   `json:"negativeHits"`
	PositiveHitRate float64 `json:"positiveHitRate"`
	PrefetchStores  int64   `json:"prefetchStores"`
	PrefetchHits    int64   `json:"prefetchHits"`
	Coalesced       int64   `json:"coalesced"`
	Stores          int64   `json:"stores"`
	Evicted         int64   `json:"evicted"`
	EvictedByte     int64   `json:"evictedBytes"`
	ServedBytes     int64   `json:"servedBytes"`
	// HitRate is hits/(hits+misses), computed server side so every client shows
	// the same number.
	HitRate       float64 `json:"hitRate"`
	ClientMaxAge  int64   `json:"clientMaxAge"`
	UnifyVariants bool    `json:"unifyVariants"`
	RequireToken  bool    `json:"requireToken"`
}

type imageCacheMeta struct {
	KeyHash   string      `json:"keyHash"`
	Status    int         `json:"status"`
	Header    http.Header `json:"header"`
	CreatedAt int64       `json:"createdAt"`
	ExpiresAt int64       `json:"expiresAt"`
	// VariantWidth/Height record the size the stored body was rendered at, so a
	// later request for a larger variant can upgrade the entry instead of being
	// served a smaller image forever.
	VariantWidth  int `json:"variantWidth,omitempty"`
	VariantHeight int `json:"variantHeight,omitempty"`
	// VariantQuality is the effective JPEG/render quality (default 90 when the
	// client did not send quality=). It lets a later higher-quality request
	// upgrade an entry even though quality is folded out of the unified key.
	VariantQuality int `json:"variantQuality,omitempty"`
	// Size is the stored body length. Content-Length is stripped from the stored
	// headers, so a hit would otherwise answer chunked and the accounting would
	// never see the bytes it saved the upstream.
	Size int64 `json:"size,omitempty"`
	// Source records how the entry was filled ("request" or "prefetch") so a
	// hit can report imageCacheSource and the admin stats can count prefetch
	// effectiveness separately. Older entries without it count as request.
	Source string `json:"source,omitempty"`
}

type imageCachePaths struct {
	hash string
	dir  string
	body string
	meta string
}

type imageCacheFill struct {
	hash string
	done chan struct{}
	once sync.Once
}

type imageMetaCacheEntry struct {
	meta imageCacheMeta
	exp  time.Time
}

func newImageCacheFromSystemConfig(cfg config.Config, sys storage.SystemConfig) *imageDiskCache {
	if !sys.ImageCacheEnabled {
		return nil
	}
	return newImageDiskCacheWithOptions(imageCacheDir(cfg), imageCacheTTL(sys), imageCacheOptionsFromSystemConfig(sys))
}

// imageCacheOptionsFromSystemConfig maps the saved configuration onto the
// runtime options. Zero values fall back to the documented defaults so an
// upgrade of an existing database keeps behaving sanely.
func imageCacheOptionsFromSystemConfig(sys storage.SystemConfig) imageCacheOptions {
	maxMB := sys.ImageCacheMaxMB
	if maxMB <= 0 {
		maxMB = storage.DefaultImageCacheMaxMB
	}
	clientDays := sys.ImageCacheClientTTLDays
	if clientDays <= 0 {
		clientDays = storage.DefaultImageCacheClientTTLDays
	}
	return imageCacheOptions{
		ClientTTL:     time.Duration(clampImageConfigInt(clientDays, 0, imageCacheClientTTLDaysLimit)) * 24 * time.Hour,
		MaxBytes:      int64(clampImageConfigInt(maxMB, 0, imageCacheMaxMBLimit)) << 20,
		UnifyVariants: sys.ImageCacheUnifyVariants,
		RequireToken:  sys.ImageCacheRequireToken,
	}
}

func (h *Handler) ensureImageCache(ctx context.Context) *imageDiskCache {
	sys := h.systemConfig(ctx)
	if !sys.ImageCacheEnabled {
		h.imageCacheMu.Lock()
		h.imageCache = nil
		h.imageCacheMu.Unlock()
		return nil
	}
	dir := imageCacheDir(h.cfg)
	ttl := imageCacheTTL(sys)
	opts := imageCacheOptionsFromSystemConfig(sys)
	h.imageCacheMu.Lock()
	defer h.imageCacheMu.Unlock()
	cache := h.imageCache
	if cache == nil || !cache.matches(dir, ttl, opts) {
		cache = newImageDiskCacheWithOptions(dir, ttl, opts)
		h.imageCache = cache
	}
	return cache
}

func imageCacheDir(cfg config.Config) string {
	cwd := strings.TrimSpace(cfg.CWD)
	dir := filepath.Join("data", imageCacheDirName)
	if cwd != "" {
		dir = filepath.Join(cwd, "data", imageCacheDirName)
	}
	return dir
}

func imageCacheTTL(sys storage.SystemConfig) time.Duration {
	days := clampImageConfigInt(sys.ImageCacheTTLDays, 1, imageCacheTTLDaysLimit)
	return time.Duration(days) * 24 * time.Hour
}

// newImageDiskCache keeps the historical constructor: no byte limit, no client
// override, size variants folded into the key. Production code goes through
// newImageDiskCacheWithOptions.
func newImageDiskCache(dir string, ttl time.Duration) *imageDiskCache {
	return newImageDiskCacheWithOptions(dir, ttl, imageCacheOptions{})
}

func newImageDiskCacheWithOptions(dir string, ttl time.Duration, opts imageCacheOptions) *imageDiskCache {
	dir = strings.TrimSpace(dir)
	if dir == "" || ttl <= 0 {
		return nil
	}
	return &imageDiskCache{dir: dir, ttl: ttl, opts: opts, now: time.Now}
}

func (c *imageDiskCache) matches(dir string, ttl time.Duration, opts imageCacheOptions) bool {
	return c != nil && c.dir == strings.TrimSpace(dir) && c.ttl == ttl && c.opts == opts
}

func imageCacheKey(nodeName string, target *url.URL) string {
	return imageCacheKeyFor(nodeName, target, false)
}

// imageCacheKeyFor builds the lookup key. When unify is set, the render options
// are dropped so one poster is stored once no matter which size the client asked
// for; the stored variant is upgraded in place when a bigger one is requested.
func imageCacheKeyFor(nodeName string, target *url.URL, unify bool) string {
	if target == nil {
		return ""
	}
	normalized := *target
	if target.RawQuery != "" {
		values, err := url.ParseQuery(target.RawQuery)
		if err != nil {
			values = normalized.Query()
		}
		for key := range values {
			lower := strings.ToLower(key)
			if imageCacheIgnoredQueryParams[lower] {
				delete(values, key)
				continue
			}
			if unify && imageCacheVariantParams[lower] {
				delete(values, key)
			}
		}
		normalized.RawQuery = values.Encode()
	}
	return strings.ToLower(strings.TrimSpace(nodeName)) + "\n" + normalized.String()
}

// imageCacheVariant reports the render size a request asked for, if any.
func imageCacheVariant(target *url.URL) (width, height int) {
	if target == nil || target.RawQuery == "" {
		return 0, 0
	}
	query := target.Query()
	for key, values := range query {
		if len(values) == 0 {
			continue
		}
		value, err := strconv.Atoi(strings.TrimSpace(values[0]))
		if err != nil || value <= 0 {
			continue
		}
		switch strings.ToLower(key) {
		case "maxwidth", "width", "fixedwidth":
			if value > width {
				width = value
			}
		case "maxheight", "height", "fixedheight":
			if value > height {
				height = value
			}
		}
	}
	return width, height
}

func imageCacheKeyHash(key string) string {
	sum := sha256.Sum256([]byte(key))
	return fmt.Sprintf("%x", sum[:])
}

func (c *imageDiskCache) get(r *http.Request, key string, reqOrigin string, env config.ProxyEnv) (*http.Response, bool) {
	res, ok, _ := c.getWithMeta(r, key, reqOrigin, env)
	return res, ok
}

func (c *imageDiskCache) getWithMeta(r *http.Request, key string, reqOrigin string, env config.ProxyEnv) (*http.Response, bool, imageCacheMeta) {
	if c == nil || key == "" || r == nil || !imageCacheLookupMethod(r.Method) || r.Header.Get("Range") != "" {
		return nil, false, imageCacheMeta{}
	}
	if c.opts.RequireToken && !hasImageTokenShape(r) {
		// An unauthenticated hit would hand a private-library cover to anyone who
		// guesses an item id. Treat it as a miss so upstream decides.
		c.rejects.Add(1)
		c.missAdd()
		return nil, false, imageCacheMeta{}
	}
	paths := c.paths(key)
	meta, ok := c.readMeta(paths, key)
	if !ok {
		c.missAdd()
		return nil, false, imageCacheMeta{}
	}
	if c.expired(meta, c.now()) {
		c.remove(paths)
		c.missAdd()
		return nil, false, imageCacheMeta{}
	}
	if isNegativeImageStatus(meta.Status) {
		// Negative entry: the upstream already told us this poster is missing or
		// failing. Answer the same status locally for a short window instead of
		// sending every retry upstream again. Failures are never client-cached.
		headers := cloneHeader(meta.Header)
		addCORSHeaders(headers, reqOrigin, env)
		headers.Del("Vary")
		headers.Del("Content-Length")
		headers.Del("Content-Encoding")
		headers.Del("Transfer-Encoding")
		deleteHeaders(headers, "ETag", "Last-Modified", "Content-Range", "Content-MD5", "Digest", "Content-Digest", "Repr-Digest", "Accept-Ranges")
		headers.Set("Cache-Control", "no-store")
		c.noteHit(meta, 0)
		return textResponse(meta.Status, "", headers), true, meta
	}
	if c.opts.UnifyVariants && imageCacheVariantUpgraded(meta, r.URL) {
		// The client now wants a bigger render than the one on disk. Leave the
		// entry in place: the miss path refetches and overwrites it.
		c.missAdd()
		return nil, false, imageCacheMeta{}
	}

	headers := cloneHeader(meta.Header)
	addCORSHeaders(headers, reqOrigin, env)
	headers.Set("Access-Control-Expose-Headers", "Accept-Ranges, Content-Range, Content-Length, Content-Type")
	headers.Del("Vary")
	if control := c.opts.clientCacheControl(); control != "" {
		headers.Set("Cache-Control", control)
	}
	if imageClientCacheFresh(r, headers) {
		if !c.cachedBodyExists(paths) {
			c.remove(paths)
			c.missAdd()
			return nil, false, imageCacheMeta{}
		}
		headers.Del("Content-Length")
		c.noteHit(meta, 0)
		return textResponse(http.StatusNotModified, "", headers), true, meta
	}
	if strings.EqualFold(r.Method, http.MethodHead) {
		if !c.cachedBodyExists(paths) {
			c.remove(paths)
			c.missAdd()
			return nil, false, imageCacheMeta{}
		}
		c.noteHit(meta, 0)
		return textResponse(meta.Status, "", headers), true, meta
	}
	body, err := os.Open(paths.body)
	if err != nil {
		c.remove(paths)
		c.missAdd()
		return nil, false, imageCacheMeta{}
	}
	if meta.Size > 0 {
		headers.Set("Content-Length", strconv.FormatInt(meta.Size, 10))
	}
	c.noteHit(meta, meta.Size)
	return &http.Response{
		StatusCode: meta.Status,
		Status:     fmt.Sprintf("%d %s", meta.Status, http.StatusText(meta.Status)),
		Header:     headers,
		Body:       body,
	}, true, meta
}

// hasFresh reports whether key already has an unexpired entry (a real image or
// a negative result). Prefetch uses it to skip work without counting a hit.
func (c *imageDiskCache) hasFresh(key string) bool {
	if c == nil || key == "" {
		return false
	}
	meta, ok := c.readMeta(c.paths(key), key)
	if !ok || c.expired(meta, c.now()) {
		return false
	}
	return meta.Status == http.StatusOK || isNegativeImageStatus(meta.Status)
}

func (m imageCacheMeta) contentLength() int64 {
	if m.Size > 0 {
		return m.Size
	}
	if m.Header == nil {
		return 0
	}
	value, err := strconv.ParseInt(strings.TrimSpace(m.Header.Get("Content-Length")), 10, 64)
	if err != nil || value <= 0 {
		return 0
	}
	return value
}

// noteHit updates the counters and refreshes the entry's LRU position. The
// on-disk mtime is only touched every imageCacheTouchInterval so a hot image
// does not turn every hit into a write.
func (c *imageDiskCache) noteHit(meta imageCacheMeta, size int64) {
	c.hits.Add(1)
	if isNegativeImageStatus(meta.Status) {
		c.negativeHit.Add(1)
	}
	if meta.Source == imageCacheSourcePrefetch {
		c.prefetchHit.Add(1)
	}
	if size > 0 {
		c.servedBytes.Add(size)
	}
	c.touch(meta.KeyHash, size)
}

func (c *imageDiskCache) missAdd() {
	c.misses.Add(1)
}

func setImageCacheHitFields(ctx context.Context, meta imageCacheMeta) {
	source := meta.Source
	if source == "" {
		source = imageCacheSourceRequest
	}
	SetAccessLogField(ctx, "imageCacheSource", source)
	if isNegativeImageStatus(meta.Status) {
		SetAccessLogField(ctx, "imageCacheNegativeHit", true)
	}
}

func imageCacheVariantUpgraded(meta imageCacheMeta, target *url.URL) bool {
	metaQuality := meta.VariantQuality
	if metaQuality <= 0 {
		metaQuality = imageCacheDefaultQuality
	}
	if imageCacheQuality(target) > metaQuality {
		return true
	}
	if meta.VariantWidth <= 0 && meta.VariantHeight <= 0 {
		return false
	}
	width, height := imageCacheVariant(target)
	if width == 0 && height == 0 {
		// The cached body is a bounded render (for example a 720px prefetch),
		// but the client asked for the original by omitting all size options.
		return true
	}
	return width > meta.VariantWidth || height > meta.VariantHeight
}

const imageCacheDefaultQuality = 90

func imageCacheQuality(target *url.URL) int {
	if target == nil || target.RawQuery == "" {
		return imageCacheDefaultQuality
	}
	for key, values := range target.Query() {
		if !strings.EqualFold(key, "quality") || len(values) == 0 {
			continue
		}
		if value, err := strconv.Atoi(strings.TrimSpace(values[0])); err == nil && value > 0 {
			return value
		}
	}
	return imageCacheDefaultQuality
}

// hasImageTokenShape accepts anything that looks like an Emby credential. The
// point is not to validate it (only upstream can) but to refuse serving the
// cache to a request that carries no credential at all.
func hasImageTokenShape(r *http.Request) bool {
	if r == nil {
		return false
	}
	if r.URL != nil {
		query := r.URL.Query()
		for _, key := range []string{"api_key", "ApiKey", "apiKey", "X-Emby-Token", "x-emby-token"} {
			if tokenShapeOK(query.Get(key)) {
				return true
			}
		}
	}
	for _, name := range []string{"X-Emby-Token", "X-MediaBrowser-Token", "Authorization", "X-Emby-Authorization"} {
		value := strings.TrimSpace(r.Header.Get(name))
		if value == "" {
			continue
		}
		if bearerOrTokenRE.MatchString(value) {
			value = strings.TrimSpace(bearerOrTokenRE.ReplaceAllString(value, ""))
		}
		if tokenShapeOK(value) {
			return true
		}
	}
	return false
}

func tokenShapeOK(value string) bool {
	value = strings.TrimSpace(value)
	if len(value) < 8 || len(value) > 512 {
		return false
	}
	for _, r := range value {
		switch {
		case r >= '0' && r <= '9', r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z':
		case r == '-', r == '_', r == '.', r == '=':
		default:
			return false
		}
	}
	return true
}

// storeNegative records a short-lived metadata-only entry for a missing or
// failing image. Only GET without Range is cached; 404 is kept longer than a
// 5xx so a deleted image stops costing upstream round trips without pinning a
// transient failure for long.
func (c *imageDiskCache) storeNegative(r *http.Request, key string, res *http.Response, headers http.Header) bool {
	if c == nil || key == "" || r == nil || res == nil || r.Header.Get("Range") != "" || !strings.EqualFold(r.Method, http.MethodGet) {
		return false
	}
	if !isNegativeImageStatus(res.StatusCode) {
		return false
	}
	ttl := imageCacheNegativeTTL5xx
	if res.StatusCode == http.StatusNotFound {
		ttl = imageCacheNegativeTTL404
	}
	paths := c.paths(key)
	if existing, ok := c.readMeta(paths, key); ok && !c.expired(existing, c.now()) && existing.Status == http.StatusOK {
		// A larger-variant refetch can fail with 404/500 while the smaller
		// cached poster is still perfectly usable. Never let a negative result
		// poison that fresh positive entry.
		return false
	}
	if err := os.MkdirAll(paths.dir, 0o755); err != nil {
		return false
	}
	now := c.now()
	meta := imageCacheMeta{
		KeyHash:   paths.hash,
		Status:    res.StatusCode,
		Header:    imageCacheStoredHeaders(headers),
		CreatedAt: now.Unix(),
		ExpiresAt: now.Add(ttl).Unix(),
	}
	data, err := json.Marshal(meta)
	if err != nil {
		return false
	}
	_ = os.Remove(paths.body)
	tmpMeta := paths.meta + "." + strconv.FormatInt(time.Now().UnixNano(), 10) + ".tmp"
	if err := os.WriteFile(tmpMeta, data, 0o644); err != nil {
		return false
	}
	if err := os.Rename(tmpMeta, paths.meta); err != nil {
		_ = os.Remove(tmpMeta)
		return false
	}
	c.setCachedMeta(paths.hash, meta, now)
	c.indexRemove(paths.hash)
	return true
}

func (c *imageDiskCache) wrapStore(r *http.Request, key string, res *http.Response, headers http.Header, onDone ...func()) bool {
	return c.wrapStoreFrom(imageCacheSourceRequest, r, key, res, headers, onDone...)
}

func (c *imageDiskCache) wrapStoreFrom(source string, r *http.Request, key string, res *http.Response, headers http.Header, onDone ...func()) bool {
	if c == nil || key == "" || r == nil || res == nil || res.Body == nil {
		return false
	}
	if !strings.EqualFold(r.Method, http.MethodGet) || r.Header.Get("Range") != "" || res.StatusCode != http.StatusOK {
		return false
	}
	if !imageCacheableContent(headers) {
		return false
	}
	paths := c.paths(key)
	if err := os.MkdirAll(paths.dir, 0o755); err != nil {
		return false
	}
	width, height := imageCacheVariant(r.URL)
	if source == imageCacheSourcePrefetch {
		// Prefetch is background work and must never replace a fresh entry just
		// written by a real client request (which may be a larger variant).
		if existing, ok := c.readMeta(paths, key); ok && !c.expired(existing, c.now()) {
			return false
		}
	}
	tmp, err := os.CreateTemp(paths.dir, filepath.Base(paths.body)+".*.tmp")
	if err != nil {
		return false
	}
	var done func()
	if len(onDone) > 0 {
		done = onDone[0]
	}
	now := c.now().Unix()
	meta := imageCacheMeta{
		KeyHash:        paths.hash,
		Status:         res.StatusCode,
		Header:         imageCacheStoredHeaders(headers),
		CreatedAt:      now,
		ExpiresAt:      now + int64(c.ttl.Seconds()),
		VariantWidth:   width,
		VariantHeight:  height,
		VariantQuality: imageCacheQuality(r.URL),
		Source:         source,
	}
	res.Body = &imageCacheWriteCloser{
		cache:    c,
		src:      res.Body,
		file:     tmp,
		keyHash:  paths.hash,
		tmpBody:  tmp.Name(),
		bodyPath: paths.body,
		metaPath: paths.meta,
		meta:     meta,
		onDone:   done,
	}
	return true
}

func (c *imageDiskCache) clientCacheControl() string {
	if c == nil {
		return ""
	}
	return c.opts.clientCacheControl()
}

func (c *imageDiskCache) CleanupExpired() {
	if c == nil {
		return
	}
	c.cleanupMu.Lock()
	defer c.cleanupMu.Unlock()
	now := c.now()
	if !c.lastCleanup.IsZero() && now.Sub(c.lastCleanup) < time.Hour {
		return
	}
	c.lastCleanup = now
	_ = filepath.WalkDir(c.dir, func(path string, d os.DirEntry, err error) error {
		if err != nil || d == nil || d.IsDir() {
			return nil
		}
		if strings.HasSuffix(d.Name(), ".tmp") {
			if info, statErr := d.Info(); statErr == nil && now.Sub(info.ModTime()) > time.Hour {
				_ = os.Remove(path)
			}
			return nil
		}
		if !strings.HasSuffix(d.Name(), ".json") {
			return nil
		}
		data, readErr := os.ReadFile(path)
		if readErr != nil {
			return nil
		}
		var meta imageCacheMeta
		hash := strings.TrimSuffix(d.Name(), ".json")
		if json.Unmarshal(data, &meta) != nil || c.expired(meta, now) {
			body := strings.TrimSuffix(path, ".json") + ".body"
			_ = os.Remove(path)
			_ = os.Remove(body)
			c.deleteCachedMeta(hash)
			c.indexRemove(hash)
		}
		return nil
	})
	c.enforceLimitLocked()
}

func (h *Handler) ImageCacheStats(ctx context.Context) (ImageCacheStats, error) {
	cache, enabled, dir := h.imageCacheForOps(ctx)
	if cache == nil {
		return ImageCacheStats{Enabled: enabled, Dir: dir}, nil
	}
	stats, err := cache.Stats(enabled)
	if stats.Dir == "" {
		stats.Dir = dir
	}
	return stats, err
}

func (h *Handler) ClearImageCache(ctx context.Context) (ImageCacheStats, error) {
	cache, enabled, dir := h.imageCacheForOps(ctx)
	if cache == nil {
		return ImageCacheStats{Enabled: enabled, Dir: dir}, nil
	}
	clearErr := cache.Clear()
	stats, statErr := cache.Stats(enabled)
	if stats.Dir == "" {
		stats.Dir = dir
	}
	if clearErr != nil {
		return stats, clearErr
	}
	return stats, statErr
}

func (h *Handler) imageCacheForOps(ctx context.Context) (*imageDiskCache, bool, string) {
	if h == nil {
		return nil, false, ""
	}
	sys := h.systemConfig(ctx)
	dir := imageCacheDir(h.cfg)
	ttl := imageCacheTTL(sys)
	opts := imageCacheOptionsFromSystemConfig(sys)
	if sys.ImageCacheEnabled {
		return h.ensureImageCache(ctx), true, dir
	}
	h.imageCacheMu.Lock()
	cache := h.imageCache
	h.imageCache = nil
	h.imageCacheMu.Unlock()
	if cache != nil {
		cache.clearCachedMeta()
	}
	return newImageDiskCacheWithOptions(dir, ttl, opts), false, dir
}

func (c *imageDiskCache) Stats(enabled bool) (ImageCacheStats, error) {
	stats := ImageCacheStats{Enabled: enabled}
	if c == nil {
		return stats, nil
	}
	stats.Dir = c.dir
	stats.MaxBytes = c.opts.MaxBytes
	stats.ClientMaxAge = int64(c.opts.ClientTTL.Seconds())
	stats.UnifyVariants = c.opts.UnifyVariants
	stats.RequireToken = c.opts.RequireToken
	stats.Hits = c.hits.Load()
	stats.Misses = c.misses.Load()
	stats.NegativeHits = c.negativeHit.Load()
	stats.PositiveHits = max(0, stats.Hits-stats.NegativeHits)
	stats.PrefetchStores = c.prefetchNew.Load()
	stats.PrefetchHits = c.prefetchHit.Load()
	stats.Coalesced = c.coalesced.Load()
	stats.Stores = c.stores.Load()
	stats.Evicted = c.evicted.Load()
	stats.EvictedByte = c.evictedByte.Load()
	stats.ServedBytes = c.servedBytes.Load()
	if total := stats.Hits + stats.Misses; total > 0 {
		stats.HitRate = float64(stats.Hits) / float64(total)
	}
	if total := stats.PositiveHits + stats.Misses; total > 0 {
		stats.PositiveHitRate = float64(stats.PositiveHits) / float64(total)
	}
	c.cleanupMu.Lock()
	defer c.cleanupMu.Unlock()
	// Once the byte index is live it already tracks every entry this process
	// stored or evicted, so reporting from it keeps the admin panel O(entries in
	// memory) instead of walking the whole cache tree on every refresh. A cold
	// index (fresh process, nothing requested yet) falls back to the walk so the
	// panel still shows what an earlier run left on disk.
	c.indexMu.Lock()
	warmIndex := c.indexLoaded
	indexEntries := len(c.index)
	indexBytes := c.indexBytes
	c.indexMu.Unlock()
	if warmIndex {
		stats.Entries = indexEntries
		stats.Bytes = indexBytes
		// Each entry is a body plus its metadata sidecar.
		stats.Files = indexEntries * 2
		return stats, nil
	}
	err := filepath.WalkDir(c.dir, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d == nil || d.IsDir() {
			return nil
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		stats.Files++
		stats.Bytes += info.Size()
		if strings.HasSuffix(d.Name(), ".body") {
			stats.Entries++
		}
		return nil
	})
	if errors.Is(err, os.ErrNotExist) {
		return stats, nil
	}
	return stats, err
}

func (c *imageDiskCache) Clear() error {
	if c == nil {
		return nil
	}
	c.cleanupMu.Lock()
	defer c.cleanupMu.Unlock()
	entries, err := os.ReadDir(c.dir)
	if errors.Is(err, os.ErrNotExist) {
		c.clearCachedMeta()
		c.resetIndex()
		c.lastCleanup = time.Time{}
		return nil
	}
	if err != nil {
		return err
	}
	var firstErr error
	for _, entry := range entries {
		if removeErr := os.RemoveAll(filepath.Join(c.dir, entry.Name())); removeErr != nil && firstErr == nil {
			firstErr = removeErr
		}
	}
	c.clearCachedMeta()
	c.resetIndex()
	c.lastCleanup = time.Time{}
	return firstErr
}

func (c *imageDiskCache) readMeta(paths imageCachePaths, key string) (imageCacheMeta, bool) {
	now := c.now()
	if meta, ok := c.cachedMeta(paths.hash, now); ok {
		return meta, true
	}
	data, err := os.ReadFile(paths.meta)
	if err != nil {
		return imageCacheMeta{}, false
	}
	var meta imageCacheMeta
	if err := json.Unmarshal(data, &meta); err != nil {
		c.remove(paths)
		return imageCacheMeta{}, false
	}
	if meta.KeyHash != imageCacheKeyHash(key) || meta.Status == 0 {
		c.remove(paths)
		return imageCacheMeta{}, false
	}
	if !isNegativeImageStatus(meta.Status) && !c.cachedBodyExists(paths) {
		c.remove(paths)
		return imageCacheMeta{}, false
	}
	c.setCachedMeta(paths.hash, meta, now)
	return meta, true
}

func (c *imageDiskCache) expired(meta imageCacheMeta, now time.Time) bool {
	nowUnix := now.Unix()
	if isNegativeImageStatus(meta.Status) {
		// Negative entries carry their own short TTL; the image cache's normal
		// multi-day retention must not extend them.
		return meta.ExpiresAt <= 0 || meta.ExpiresAt <= nowUnix
	}
	ttlSeconds := int64(c.ttl.Seconds())
	if meta.CreatedAt > 0 && ttlSeconds > 0 {
		return meta.CreatedAt+ttlSeconds <= nowUnix
	}
	if meta.ExpiresAt > 0 {
		return meta.ExpiresAt <= nowUnix
	}
	return true
}

func isNegativeImageStatus(status int) bool {
	return status == http.StatusNotFound || (status >= 500 && status <= 599)
}

func (c *imageDiskCache) paths(key string) imageCachePaths {
	hex := imageCacheKeyHash(key)
	return c.pathsForHash(hex)
}

func (c *imageDiskCache) pathsForHash(hex string) imageCachePaths {
	dir := filepath.Join(c.dir, hex[:2])
	base := filepath.Join(dir, hex)
	return imageCachePaths{hash: hex, dir: dir, body: base + ".body", meta: base + ".json"}
}

func (c *imageDiskCache) remove(paths imageCachePaths) {
	_ = os.Remove(paths.meta)
	_ = os.Remove(paths.body)
	c.deleteCachedMeta(paths.hash)
	c.indexRemove(paths.hash)
}

func (c *imageDiskCache) cachedBodyExists(paths imageCachePaths) bool {
	_, err := os.Stat(paths.body)
	return err == nil
}

// --- byte accounting and LRU eviction -------------------------------------
//
// The index is the authoritative byte count for eviction. It is loaded from disk
// once per process and then maintained incrementally on store, remove and clear,
// so the limit check costs an add and a comparison instead of a full walk.

func (c *imageDiskCache) ensureIndex() {
	c.indexMu.Lock()
	loaded := c.indexLoaded
	c.indexMu.Unlock()
	if loaded {
		return
	}
	index := map[string]imageIndexEntry{}
	var total int64
	_ = filepath.WalkDir(c.dir, func(path string, d os.DirEntry, err error) error {
		if err != nil || d == nil || d.IsDir() || !strings.HasSuffix(d.Name(), ".body") {
			return nil
		}
		info, statErr := d.Info()
		if statErr != nil {
			return nil
		}
		hash := strings.TrimSuffix(d.Name(), ".body")
		index[hash] = imageIndexEntry{size: info.Size(), atime: info.ModTime().Unix()}
		total += info.Size()
		return nil
	})
	c.indexMu.Lock()
	if !c.indexLoaded {
		c.index = index
		c.indexBytes = total
		c.indexLoaded = true
	}
	c.indexMu.Unlock()
}

func (c *imageDiskCache) indexAdd(hash string, size int64) {
	if hash == "" {
		return
	}
	c.ensureIndex()
	now := c.now().Unix()
	c.indexMu.Lock()
	defer c.indexMu.Unlock()
	if c.index == nil {
		c.index = map[string]imageIndexEntry{}
	}
	if previous, ok := c.index[hash]; ok {
		c.indexBytes -= previous.size
	}
	c.index[hash] = imageIndexEntry{size: size, atime: now}
	c.indexBytes += size
}

func (c *imageDiskCache) indexRemove(hash string) {
	if hash == "" {
		return
	}
	c.indexMu.Lock()
	defer c.indexMu.Unlock()
	if previous, ok := c.index[hash]; ok {
		c.indexBytes -= previous.size
		if c.indexBytes < 0 {
			c.indexBytes = 0
		}
		delete(c.index, hash)
	}
}

func (c *imageDiskCache) indexTotalBytes() int64 {
	if c == nil {
		return 0
	}
	c.ensureIndex()
	c.indexMu.Lock()
	defer c.indexMu.Unlock()
	return c.indexBytes
}

// touch refreshes the LRU position of an entry and, at most every
// imageCacheTouchInterval, its mtime so the ordering survives a restart.
func (c *imageDiskCache) touch(hash string, size int64) {
	if hash == "" {
		return
	}
	c.ensureIndex()
	now := c.now()
	c.indexMu.Lock()
	entry, ok := c.index[hash]
	if !ok {
		if size > 0 {
			c.index[hash] = imageIndexEntry{size: size, atime: now.Unix()}
			c.indexBytes += size
		}
		c.indexMu.Unlock()
		return
	}
	entry.atime = now.Unix()
	touchDisk := now.Sub(time.Unix(entry.touchedAt, 0)) >= imageCacheTouchInterval
	if touchDisk {
		entry.touchedAt = now.Unix()
	}
	c.index[hash] = entry
	c.indexMu.Unlock()
	if touchDisk {
		paths := c.pathsForHash(hash)
		_ = os.Chtimes(paths.body, now, now)
	}
}

// enforceLimitLocked evicts least-recently-used entries until the cache is back
// under the configured ceiling. Callers must hold cleanupMu.
func (c *imageDiskCache) enforceLimitLocked() {
	max := c.opts.MaxBytes
	if max <= 0 {
		return
	}
	used := c.indexTotalBytes()
	if used <= max {
		return
	}
	target := int64(float64(max) * imageCacheEvictTargetRatio)
	c.indexMu.Lock()
	candidates := make([]struct {
		hash  string
		atime int64
		size  int64
	}, 0, len(c.index))
	for hash, entry := range c.index {
		candidates = append(candidates, struct {
			hash  string
			atime int64
			size  int64
		}{hash: hash, atime: entry.atime, size: entry.size})
	}
	c.indexMu.Unlock()
	sort.Slice(candidates, func(i, j int) bool { return candidates[i].atime < candidates[j].atime })
	for _, candidate := range candidates {
		if used <= target {
			break
		}
		paths := c.pathsForHash(candidate.hash)
		_ = os.Remove(paths.meta)
		_ = os.Remove(paths.body)
		c.deleteCachedMeta(candidate.hash)
		c.indexRemove(candidate.hash)
		used -= candidate.size
		c.evicted.Add(1)
		c.evictedByte.Add(candidate.size)
	}
}

func (c *imageDiskCache) resetIndex() {
	c.indexMu.Lock()
	c.index = nil
	c.indexBytes = 0
	c.indexLoaded = false
	c.indexMu.Unlock()
}

func (c *imageDiskCache) beginFill(key string) (*imageCacheFill, bool) {
	if c == nil || key == "" {
		return nil, true
	}
	hash := imageCacheKeyHash(key)
	c.fillMu.Lock()
	defer c.fillMu.Unlock()
	if c.fills == nil {
		c.fills = map[string]*imageCacheFill{}
	}
	if fill := c.fills[hash]; fill != nil {
		return fill, false
	}
	fill := &imageCacheFill{hash: hash, done: make(chan struct{})}
	c.fills[hash] = fill
	return fill, true
}

func (c *imageDiskCache) waitFill(ctx context.Context, fill *imageCacheFill) error {
	if fill == nil {
		return nil
	}
	select {
	case <-fill.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (c *imageDiskCache) finishFill(fill *imageCacheFill) {
	if c == nil || fill == nil {
		return
	}
	fill.once.Do(func() {
		c.fillMu.Lock()
		if c.fills[fill.hash] == fill {
			delete(c.fills, fill.hash)
		}
		c.fillMu.Unlock()
		close(fill.done)
	})
}

func (c *imageDiskCache) cachedMeta(hash string, now time.Time) (imageCacheMeta, bool) {
	if c == nil || hash == "" {
		return imageCacheMeta{}, false
	}
	c.metaMu.RLock()
	entry, ok := c.metaCache[hash]
	c.metaMu.RUnlock()
	if !ok {
		return imageCacheMeta{}, false
	}
	if now.After(entry.exp) {
		c.deleteCachedMeta(hash)
		return imageCacheMeta{}, false
	}
	return cloneImageCacheMeta(entry.meta), true
}

func (c *imageDiskCache) setCachedMeta(hash string, meta imageCacheMeta, now time.Time) {
	if c == nil || hash == "" {
		return
	}
	c.metaMu.Lock()
	defer c.metaMu.Unlock()
	if c.metaCache == nil {
		c.metaCache = map[string]imageMetaCacheEntry{}
	}
	c.metaCache[hash] = imageMetaCacheEntry{meta: cloneImageCacheMeta(meta), exp: now.Add(imageCacheMetaCacheTTL)}
	if len(c.metaCache) <= imageCacheMetaCacheMaxItems {
		return
	}
	for key, entry := range c.metaCache {
		if now.After(entry.exp) {
			delete(c.metaCache, key)
		}
	}
	for len(c.metaCache) > imageCacheMetaCacheMaxItems {
		for key := range c.metaCache {
			delete(c.metaCache, key)
			break
		}
	}
}

func (c *imageDiskCache) deleteCachedMeta(hash string) {
	if c == nil || hash == "" {
		return
	}
	c.metaMu.Lock()
	delete(c.metaCache, hash)
	c.metaMu.Unlock()
}

func (c *imageDiskCache) clearCachedMeta() {
	if c == nil {
		return
	}
	c.metaMu.Lock()
	c.metaCache = nil
	c.metaMu.Unlock()
}

func cloneImageCacheMeta(meta imageCacheMeta) imageCacheMeta {
	meta.Header = cloneHeader(meta.Header)
	return meta
}

type imageCacheWriteCloser struct {
	cache    *imageDiskCache
	src      io.ReadCloser
	file     *os.File
	keyHash  string
	tmpBody  string
	bodyPath string
	metaPath string
	meta     imageCacheMeta
	onDone   func()
	written  int64
	done     bool
	failed   bool
}

func (w *imageCacheWriteCloser) Read(p []byte) (int, error) {
	n, err := w.src.Read(p)
	if n > 0 && !w.failed {
		if _, writeErr := w.file.Write(p[:n]); writeErr != nil {
			w.failed = true
		} else {
			w.written += int64(n)
		}
	}
	if err == io.EOF {
		w.commit()
	}
	return n, err
}

func (w *imageCacheWriteCloser) Close() error {
	if !w.done {
		w.abort()
	}
	return w.src.Close()
}

func (w *imageCacheWriteCloser) commit() {
	if w.done {
		return
	}
	w.done = true
	defer w.finish()
	if w.failed {
		_ = w.file.Close()
		_ = os.Remove(w.tmpBody)
		return
	}
	if err := w.file.Close(); err != nil {
		_ = os.Remove(w.tmpBody)
		return
	}
	if err := os.Rename(w.tmpBody, w.bodyPath); err != nil {
		_ = os.Remove(w.tmpBody)
		return
	}
	w.meta.Size = w.written
	data, err := json.Marshal(w.meta)
	if err != nil {
		_ = os.Remove(w.bodyPath)
		return
	}
	tmpMeta := w.metaPath + "." + strconv.FormatInt(time.Now().UnixNano(), 10) + ".tmp"
	if err := os.WriteFile(tmpMeta, data, 0o644); err != nil {
		_ = os.Remove(w.bodyPath)
		return
	}
	if err := os.Rename(tmpMeta, w.metaPath); err != nil {
		_ = os.Remove(tmpMeta)
		_ = os.Remove(w.bodyPath)
		return
	}
	if w.cache != nil {
		w.cache.setCachedMeta(w.keyHash, w.meta, w.cache.now())
		w.cache.indexAdd(w.keyHash, w.written)
		w.cache.stores.Add(1)
		if w.meta.Source == imageCacheSourcePrefetch {
			w.cache.prefetchNew.Add(1)
		}
		w.cache.cleanupMu.Lock()
		w.cache.enforceLimitLocked()
		w.cache.cleanupMu.Unlock()
	}
}

func (w *imageCacheWriteCloser) abort() {
	w.done = true
	_ = w.file.Close()
	_ = os.Remove(w.tmpBody)
	w.finish()
}

func (w *imageCacheWriteCloser) finish() {
	if w.onDone == nil {
		return
	}
	done := w.onDone
	w.onDone = nil
	done()
}

func imageCacheLookupMethod(method string) bool {
	return strings.EqualFold(method, http.MethodGet) || strings.EqualFold(method, http.MethodHead)
}

func imageCacheableContent(headers http.Header) bool {
	contentType := strings.ToLower(strings.TrimSpace(headers.Get("Content-Type")))
	if contentType == "" {
		return true
	}
	return strings.HasPrefix(contentType, "image/")
}

func imageCacheStoredHeaders(headers http.Header) http.Header {
	out := cloneHeader(headers)
	deleteHeaders(out,
		"Access-Control-Allow-Credentials",
		"Access-Control-Allow-Origin",
		"Access-Control-Expose-Headers",
		"Content-Length",
		"Set-Cookie",
		"Transfer-Encoding",
		"Vary",
	)
	return out
}

func imageClientCacheFresh(r *http.Request, headers http.Header) bool {
	if r == nil {
		return false
	}
	etag := strings.TrimSpace(headers.Get("ETag"))
	if etag != "" && imageETagMatches(r.Header.Get("If-None-Match"), etag) {
		return true
	}
	ifModifiedSince := strings.TrimSpace(r.Header.Get("If-Modified-Since"))
	lastModified := strings.TrimSpace(headers.Get("Last-Modified"))
	if ifModifiedSince == "" || lastModified == "" {
		return false
	}
	clientTime, err := http.ParseTime(ifModifiedSince)
	if err != nil {
		return false
	}
	cacheTime, err := http.ParseTime(lastModified)
	if err != nil {
		return false
	}
	return !cacheTime.After(clientTime)
}

func imageETagMatches(ifNoneMatch string, etag string) bool {
	ifNoneMatch = strings.TrimSpace(ifNoneMatch)
	if ifNoneMatch == "" {
		return false
	}
	if ifNoneMatch == "*" {
		return true
	}
	for _, value := range strings.Split(ifNoneMatch, ",") {
		if strings.TrimSpace(value) == etag {
			return true
		}
	}
	return false
}
