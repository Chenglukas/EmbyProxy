package proxy

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"embyproxy/internal/config"
	"embyproxy/internal/logging"
	"embyproxy/internal/storage"
)

// newProxyE2EHandler builds a handler backed by a real SQLite store and a
// throwaway working directory, so the image cache writes into a temp data/
// folder instead of the checkout.
func newProxyE2EHandler(t *testing.T, node storage.Node, mutate func(*storage.SystemConfig)) *Handler {
	t.Helper()
	ctx := context.Background()
	store := newProxyTestStore(t)
	if node.Name == "" {
		node.Name = "node"
	}
	if node.Secret == "" {
		node.Secret = "secret"
	}
	if node.Target == "" {
		node.Target = "https://upstream.example"
	}
	if err := store.SaveNode(ctx, "admin", node); err != nil {
		t.Fatal(err)
	}
	sys := storage.DefaultSystemConfig()
	if mutate != nil {
		mutate(&sys)
	}
	if err := store.SaveSystemConfig(ctx, sys); err != nil {
		t.Fatal(err)
	}
	return New(config.Config{AdminToken: "e2e-admin-token-123456", CWD: t.TempDir()}, store, nil, logging.New("silent", false))
}

// TestImageCacheServesSecondRequestFromDisk proves the whole path: upstream is
// contacted once, the body is committed to disk, and the second client request
// is answered from the cache with a long-lived immutable cache header.
func TestImageCacheServesSecondRequestFromDisk(t *testing.T) {
	h := newProxyE2EHandler(t, storage.Node{}, func(sys *storage.SystemConfig) {
		sys.ImageCacheEnabled = true
		sys.ImageCacheMaxMB = 64
		sys.ImageCacheClientTTLDays = 30
		sys.ImageCacheUnifyVariants = true
	})

	png := []byte(strings.Repeat("P", 4096))
	var upstreamCalls int32
	h.imageFollowClient = &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		atomic.AddInt32(&upstreamCalls, 1)
		return bytesResponse(http.StatusOK, png, http.Header{
			"Content-Type":   []string{"image/png"},
			"Content-Length": []string{"4096"},
		}), nil
	})}

	const uri = "/node/secret/emby/Items/1/Images/Primary?maxWidth=300&tag=abc"
	do := func() *httptest.ResponseRecorder {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "https://proxy.example"+uri, nil))
		return rec
	}

	first := do()
	if first.Code != http.StatusOK {
		t.Fatalf("first status = %d, want 200; body = %q", first.Code, first.Body.String())
	}
	if first.Body.Len() != len(png) {
		t.Fatalf("first body = %d bytes, want %d", first.Body.Len(), len(png))
	}
	control := first.Header().Get("Cache-Control")
	if !strings.Contains(control, "max-age=2592000") || !strings.Contains(control, "immutable") {
		t.Fatalf("first Cache-Control = %q, want a 30 day immutable policy", control)
	}

	second := do()
	if second.Code != http.StatusOK {
		t.Fatalf("second status = %d, want 200", second.Code)
	}
	if got := atomic.LoadInt32(&upstreamCalls); got != 1 {
		t.Fatalf("upstream was contacted %d times, want 1 (second request must come from the disk cache)", got)
	}
	if second.Body.Len() != len(png) {
		t.Fatalf("cached body = %d bytes, want %d", second.Body.Len(), len(png))
	}
	if got := second.Header().Get("Content-Length"); got != "4096" {
		t.Fatalf("cached Content-Length = %q, want 4096", got)
	}
	stats, err := h.imageCache.Stats(true)
	if err != nil {
		t.Fatal(err)
	}
	if stats.Hits < 1 || stats.Misses < 1 {
		t.Fatalf("cache stats hits/misses = %d/%d, want at least one of each", stats.Hits, stats.Misses)
	}
}

// TestDirectPlayRedirectHidesUpstreamBehindSignedLink proves the 302 path: the
// client first receives a link to the proxy itself, and only following that
// link reaches the upstream origin with the user's token attached.
func TestDirectPlayRedirectHidesUpstreamBehindSignedLink(t *testing.T) {
	h := newProxyE2EHandler(t, storage.Node{DirectPlay: storage.DirectPlayRedirect}, func(sys *storage.SystemConfig) {
		sys.DirectPlaySignedURL = true
	})
	h.playbackStreamClient = failRoundTripClient(t, "direct play must not stream through the proxy")
	h.defaultFollowClient = failRoundTripClient(t, "direct play must not use the default client")
	h.playbackActionClient = failRoundTripClient(t, "direct play must not use the playback action client")
	h.imageFollowClient = failRoundTripClient(t, "direct play must not use the image client")
	h.noRedirectClient = failRoundTripClient(t, "direct play must not use the plain client")

	const uri = "https://proxy.example/node/secret/emby/videos/1/stream.mkv?api_key=usertoken123"
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, uri, nil))
	if rec.Code != http.StatusFound {
		t.Fatalf("status = %d, want 302; body = %q", rec.Code, rec.Body.String())
	}
	location := rec.Header().Get("Location")
	if strings.Contains(location, "upstream.example") || strings.Contains(location, "usertoken123") {
		t.Fatalf("client redirect leaks the upstream origin or the token: %q", location)
	}
	if !strings.Contains(location, "/node/secret/__dp__/") {
		t.Fatalf("client redirect = %q, want a sealed link under /node/secret/__dp__/", location)
	}

	// The redemption route (/node/secret/__dp__/<token>) additionally runs the
	// DNS-based host gate (rawHostBlocked), which needs a resolvable public host
	// and therefore cannot be driven offline. Prove the sealed payload instead:
	// the token the client received really opens the exact upstream URL.
	token := location[strings.LastIndex(location, "/")+1:]
	redeemed, err := h.openDirectPlayTarget(token)
	if err != nil {
		t.Fatalf("sealed token did not open: %v", err)
	}
	if !strings.HasPrefix(redeemed, "https://upstream.example/emby/videos/1/stream.mkv") {
		t.Fatalf("redeemed target = %q, want the upstream stream", redeemed)
	}
	if !strings.Contains(redeemed, "api_key=usertoken123") {
		t.Fatalf("redeemed target = %q, want the user token carried over", redeemed)
	}
}

// TestDirectPlaySignedLinkRejectsTamperedToken keeps the sealed link honest:
// a flipped byte must not turn into a redirect.
func TestDirectPlaySignedLinkRejectsTamperedToken(t *testing.T) {
	h := newProxyE2EHandler(t, storage.Node{DirectPlay: storage.DirectPlayRedirect}, func(sys *storage.SystemConfig) {
		sys.DirectPlaySignedURL = true
	})
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "https://proxy.example/node/secret/emby/videos/1/stream.mkv?api_key=usertoken123", nil))
	location := rec.Header().Get("Location")
	if location == "" {
		t.Fatal("no redirect to tamper with")
	}
	tampered := location[:len(location)-2] + "AA"

	out := httptest.NewRecorder()
	h.ServeHTTP(out, httptest.NewRequest(http.MethodGet, tampered, nil))
	if out.Code == http.StatusFound {
		t.Fatalf("tampered token was accepted: %d -> %q", out.Code, out.Header().Get("Location"))
	}
}
