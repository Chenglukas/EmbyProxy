package proxy

import (
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"embyproxy/internal/storage"
)

func TestAPISWRKeySeparatesQueryOnlyTokensAfterImpersonationRewrite(t *testing.T) {
	target, _ := url.Parse("https://upstream.example/emby/Users/u/Items/Latest?Limit=2")
	makeKey := func(token string) string {
		req := httptest.NewRequest(http.MethodGet, "https://proxy.example/node/emby/Users/u/Items/Latest?Limit=2&api_key="+token, nil)
		outbound := http.Header{"X-Emby-Token": []string{token}}
		return apiSWRKey(req, "node", target, outbound)
	}
	if a, b := makeKey("token-user-a"), makeKey("token-user-b"); a == "" || a == b {
		t.Fatalf("query-token identities collided after rewrite: %q vs %q", a, b)
	}
}

func TestImageCacheQualityUpgrade(t *testing.T) {
	parse := func(raw string) *url.URL {
		u, err := url.Parse(raw)
		if err != nil {
			t.Fatal(err)
		}
		return u
	}
	meta := imageCacheMeta{VariantWidth: 720, VariantQuality: 30}
	if !imageCacheVariantUpgraded(meta, parse("https://upstream.example/Images/Primary?maxWidth=720&quality=100")) {
		t.Fatal("quality 100 must upgrade a quality 30 entry")
	}
	if imageCacheVariantUpgraded(meta, parse("https://upstream.example/Images/Primary?maxWidth=720&quality=30")) {
		t.Fatal("same quality must not upgrade")
	}
	if imageCacheVariantUpgraded(meta, parse("https://upstream.example/Images/Primary?maxWidth=720&quality=20")) {
		t.Fatal("lower quality must not upgrade")
	}
	if !imageCacheVariantUpgraded(meta, parse("https://upstream.example/Images/Primary?maxWidth=720")) {
		t.Fatal("default quality 90 must upgrade a quality 30 entry")
	}
	legacy := imageCacheMeta{VariantWidth: 720}
	if !imageCacheVariantUpgraded(legacy, parse("https://upstream.example/Images/Primary?maxWidth=720&quality=95")) {
		t.Fatal("legacy entry without recorded quality must be treated as default 90")
	}
}

func TestStreamProbeSameLengthNewValidatorClearsFirstByte(t *testing.T) {
	cache := newStreamProbeCache()
	now := time.Now()
	cache.now = func() time.Time { return now }
	key := hotKey{1}
	headerA := http.Header{}
	headerA.Set("ETag", `"etag-a"`)
	headerA.Set("Content-Type", "video/mp4")
	vA := streamProbeValidator(headerA)
	cache.remember(key, 4096, vA, headerA)
	cache.setFirstByte(key, 4096, vA, 0x41)
	if e := cache.entries[key]; !e.hasFirstByte || e.firstByte != 0x41 {
		t.Fatalf("first byte not stored: %+v", e)
	}
	headerB := http.Header{}
	headerB.Set("ETag", `"etag-b"`)
	headerB.Set("Content-Type", "video/mp4")
	vB := streamProbeValidator(headerB)
	if vA == "" || vB == "" || vA == vB {
		t.Fatalf("validator helper = %q / %q", vA, vB)
	}
	cache.remember(key, 4096, vB, headerB)
	if e := cache.entries[key]; e.hasFirstByte {
		t.Fatalf("same-length new validator kept stale first byte: %+v", e)
	}
	cache.setFirstByte(key, 4096, vA, 0x42)
	if e := cache.entries[key]; e.hasFirstByte {
		t.Fatalf("stale validator wrote first byte: %+v", e)
	}
	weak := http.Header{}
	weak.Set("ETag", `W/"weak-a"`)
	cache.remember(key, 4096, streamProbeValidator(weak), weak)
	if e := cache.entries[key]; e.validator != "" {
		t.Fatalf("weak ETag accepted as validator: %+v", e)
	}
}

func TestHotReadBytesUnwrapsFirstByteTap(t *testing.T) {
	hot := &hotBody{ReadCloser: io.NopCloser(strings.NewReader("")), cached: 1234}
	wrapped := &firstByteTap{ReadCloser: hot}
	body := &cancelOnCloseBody{ReadCloser: wrapped}
	if got := hotReadBytes(body); got != 1234 {
		t.Fatalf("hotReadBytes = %d, want 1234", got)
	}
	var nilBody io.ReadCloser
	if got := hotReadBytes(nilBody); got != 0 {
		t.Fatalf("nil hotReadBytes = %d", got)
	}
}

func TestMaybeInvalidateSWRExcludesPlaybackInfo(t *testing.T) {
	h := newProxyTestHandler(t, storage.Node{})
	defer h.CloseAllIdleConnections()
	h.swr = newAPISWRCacheFromEnv()
	h.swr.now = time.Now
	listPath := "/emby/Users/u/Items"
	listReq := httptest.NewRequest(http.MethodGet, "https://proxy.example/node"+listPath+"?Limit=2", nil)
	listReq.Header.Set("Authorization", "Bearer user-a")
	meta := apiSWRMetaForRequest(listReq, "node", listPath)
	if meta.Kind == "" || meta.Identity == "" || meta.UserID == "" {
		t.Fatalf("unexpected list meta: %+v", meta)
	}
	if !h.swr.storeAtEpoch("list-key", h.swr.nodeEpochValue("node"), meta, http.StatusOK, http.Header{"Content-Type": {"application/json"}}, []byte(`[]`)) {
		t.Fatal("failed to seed SWR entry")
	}
	// A POST PlaybackInfo is read-only negotiation; it must not evict the
	// user's cached item lists.
	playbackInfo := httptest.NewRequest(http.MethodPost, "https://proxy.example/node/emby/Users/u/Items/i1/PlaybackInfo", strings.NewReader(`{}`))
	playbackInfo.Header.Set("Authorization", "Bearer user-a")
	h.maybeInvalidateSWRForMutation(playbackInfo, "node", "/emby/Users/u/Items/i1/PlaybackInfo")
	if _, state, _ := h.swr.lookup("list-key"); state == "miss" {
		t.Fatal("PlaybackInfo evicted the user's SWR entries")
	}
	// A real favorite mutation still invalidates that user's cached lists.
	fav := httptest.NewRequest(http.MethodPost, "https://proxy.example/node/emby/Users/u/FavoriteItems/i1", nil)
	fav.Header.Set("Authorization", "Bearer user-a")
	h.maybeInvalidateSWRForMutation(fav, "node", "/emby/Users/u/FavoriteItems/i1")
	if _, state, _ := h.swr.lookup("list-key"); state != "miss" {
		t.Fatalf("favorite mutation did not invalidate cached list: state=%s", state)
	}
}
