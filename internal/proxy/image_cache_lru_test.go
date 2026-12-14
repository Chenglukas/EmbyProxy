package proxy

import (
	"io"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"

	"embyproxy/internal/config"
	"embyproxy/internal/storage"
)

// storeCachedImage drives the store path to completion so the entry is committed
// to disk and counted in the byte index.
func storeCachedImage(t *testing.T, cache *imageDiskCache, key, body string) {
	t.Helper()
	headers := http.Header{"Content-Type": []string{"image/jpeg"}}
	res := bytesResponse(http.StatusOK, []byte(body), headers)
	cache.wrapStore(httptestRequest(http.MethodGet), key, res, res.Header)
	if _, err := io.Copy(io.Discard, res.Body); err != nil {
		t.Fatalf("drain stored body: %v", err)
	}
	_ = res.Body.Close()
}

func TestImageDiskCacheEnforcesByteLimit(t *testing.T) {
	cache := newImageDiskCacheWithOptions(t.TempDir(), time.Hour, imageCacheOptions{MaxBytes: 500})
	body := strings.Repeat("x", 200)
	for _, key := range []string{"key-a", "key-b", "key-c", "key-d"} {
		storeCachedImage(t, cache, key, body)
	}

	cache.indexMu.Lock()
	total := cache.indexBytes
	entries := len(cache.index)
	cache.indexMu.Unlock()

	// The limit is enforced by trimming to 90% of MaxBytes, so the invariant is
	// "never above the cap", not "exactly at the cap".
	if total > 500 {
		t.Fatalf("index holds %d bytes, limit is 500", total)
	}
	if entries == 0 {
		t.Fatal("all entries were evicted")
	}
	if got := cache.evicted.Load(); got == 0 {
		t.Fatal("eviction counter stayed at 0 despite the limit being exceeded")
	}
	if got := cache.evictedByte.Load(); got == 0 {
		t.Fatal("evicted byte counter stayed at 0")
	}
}

func TestImageDiskCacheCountsHitsAndMisses(t *testing.T) {
	cache := newImageDiskCacheWithOptions(t.TempDir(), time.Hour, imageCacheOptions{MaxBytes: 8 << 20})
	storeCachedImage(t, cache, "hit-key", "payload")

	req := httptestRequest(http.MethodGet)
	hit, ok := cache.get(req, "hit-key", "", config.ProxyEnv{})
	if !ok {
		t.Fatal("expected a cache hit")
	}
	_ = hit.Body.Close()
	if _, ok := cache.get(req, "absent-key", "", config.ProxyEnv{}); ok {
		t.Fatal("expected a miss for an absent key")
	}

	stats, err := cache.Stats(true)
	if err != nil {
		t.Fatal(err)
	}
	if stats.Hits != 1 || stats.Misses != 1 {
		t.Fatalf("hits/misses = %d/%d, want 1/1", stats.Hits, stats.Misses)
	}
	if stats.HitRate != 0.5 {
		t.Fatalf("hit rate = %v, want 0.5", stats.HitRate)
	}
	if stats.ServedBytes <= 0 {
		t.Fatalf("served bytes = %d, want > 0", stats.ServedBytes)
	}
	if stats.MaxBytes <= 0 {
		t.Fatalf("max bytes = %d, want a positive cap", stats.MaxBytes)
	}
}

func TestImageDiskCacheRequireTokenRejectsAnonymousHit(t *testing.T) {
	cache := newImageDiskCacheWithOptions(t.TempDir(), time.Hour, imageCacheOptions{RequireToken: true})
	storeCachedImage(t, cache, "private-key", "payload")

	anonymous, _ := http.NewRequest(http.MethodGet, "https://proxy.example/Items/1/Images/Primary", nil)
	if _, ok := cache.get(anonymous, "private-key", "", config.ProxyEnv{}); ok {
		t.Fatal("anonymous request was served from cache while RequireToken is on")
	}
	if cache.rejects.Load() != 1 {
		t.Fatalf("rejects = %d, want 1", cache.rejects.Load())
	}

	withToken, _ := http.NewRequest(http.MethodGet, "https://proxy.example/Items/1/Images/Primary?api_key=abcd1234", nil)
	served, ok := cache.get(withToken, "private-key", "", config.ProxyEnv{})
	if !ok {
		t.Fatal("token-bearing request should still hit the cache")
	}
	_ = served.Body.Close()
}

func TestImageCacheClientControlIsLongLivedAndImmutable(t *testing.T) {
	cache := newImageDiskCacheWithOptions(t.TempDir(), time.Hour, imageCacheOptions{ClientTTL: 30 * 24 * time.Hour})
	got := cache.clientCacheControl()
	want := "public, max-age=2592000, s-maxage=2592000, immutable"
	if got != want {
		t.Fatalf("cache-control = %q, want %q", got, want)
	}
	if got := (imageCacheOptions{}).clientCacheControl(); got != "" {
		t.Fatalf("zero TTL should emit no override, got %q", got)
	}
}

func TestImageCacheKeyForUnifiesSizeVariants(t *testing.T) {
	small, err := url.Parse("https://upstream.example/emby/Items/7/Images/Primary?maxWidth=200&tag=abc")
	if err != nil {
		t.Fatal(err)
	}
	large, err := url.Parse("https://upstream.example/emby/Items/7/Images/Primary?maxWidth=1200&maxHeight=675&quality=90&tag=abc")
	if err != nil {
		t.Fatal(err)
	}

	if imageCacheKeyFor("node", small, true) != imageCacheKeyFor("node", large, true) {
		t.Fatal("unified keys still differ by size parameters")
	}
	if imageCacheKeyFor("node", small, false) == imageCacheKeyFor("node", large, false) {
		t.Fatal("legacy keys must keep the size parameters")
	}
	if imageCacheKeyFor("node", small, false) != imageCacheKey("node", small) {
		t.Fatal("imageCacheKey must keep the legacy (non-unified) behaviour")
	}
}

func TestImageCacheVariantUpgradeRefetchesInsteadOfDowngrading(t *testing.T) {
	cache := newImageDiskCacheWithOptions(t.TempDir(), time.Hour, imageCacheOptions{UnifyVariants: true})
	key := "variant-key"

	smallHeaders := http.Header{"Content-Type": []string{"image/jpeg"}}
	smallURL, _ := url.Parse("https://upstream.example/Items/9/Images/Primary?maxWidth=200&tag=t")
	smallReq := httptestRequest(http.MethodGet)
	smallReq.URL = smallURL
	res := bytesResponse(http.StatusOK, []byte("small-body"), smallHeaders)
	cache.wrapStore(smallReq, key, res, res.Header)
	if _, err := io.Copy(io.Discard, res.Body); err != nil {
		t.Fatal(err)
	}
	_ = res.Body.Close()

	bigURL, _ := url.Parse("https://upstream.example/Items/9/Images/Primary?maxWidth=1600&tag=t")
	bigReq := httptestRequest(http.MethodGet)
	bigReq.URL = bigURL
	if got, ok := cache.get(bigReq, key, "", config.ProxyEnv{}); ok {
		_ = got.Body.Close()
		t.Fatal("a larger variant request was served the smaller cached render")
	}

	sameReq := httptestRequest(http.MethodGet)
	sameReq.URL, _ = url.Parse("https://upstream.example/Items/9/Images/Primary?maxWidth=150&tag=t")
	hit, ok := cache.get(sameReq, key, "", config.ProxyEnv{})
	if !ok {
		t.Fatal("a request no larger than the cached render should still hit")
	}
	_ = hit.Body.Close()
}

func TestImageCacheOptionsFromSystemConfigBounds(t *testing.T) {
	opts := imageCacheOptionsFromSystemConfig(storage.DefaultSystemConfig())
	if opts.MaxBytes <= 0 {
		t.Fatalf("max bytes = %d, want a positive default", opts.MaxBytes)
	}
	if !opts.UnifyVariants {
		t.Fatal("variant unification should be on by default")
	}
	if opts.ClientTTL != 30*24*time.Hour {
		t.Fatalf("client TTL = %v, want 30 days", opts.ClientTTL)
	}
}

func TestImageCacheStoreStripsContentLengthButKeepsSize(t *testing.T) {
	cache := newImageDiskCache(t.TempDir(), time.Hour)
	body := strings.Repeat("y", 128)
	headers := http.Header{
		"Content-Type":   []string{"image/png"},
		"Content-Length": []string{"128"},
	}
	res := bytesResponse(http.StatusOK, []byte(body), headers)
	cache.wrapStore(httptestRequest(http.MethodGet), "size-key", res, res.Header)
	if _, err := io.Copy(io.Discard, res.Body); err != nil {
		t.Fatal(err)
	}
	_ = res.Body.Close()

	hit, ok := cache.get(httptestRequest(http.MethodGet), "size-key", "", config.ProxyEnv{})
	if !ok {
		t.Fatal("expected a hit right after storing")
	}
	defer hit.Body.Close()
	if got := hit.Header.Get("Content-Length"); got != "128" {
		t.Fatalf("content-length on hit = %q, want 128", got)
	}
}
