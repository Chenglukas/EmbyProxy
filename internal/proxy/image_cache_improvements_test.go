package proxy

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"embyproxy/internal/config"
	"embyproxy/internal/logging"
	"embyproxy/internal/storage"
)

func TestImageCacheKeyIgnoresVolatileClientAndCacheBusterParams(t *testing.T) {
	mustParse := func(raw string) *url.URL {
		t.Helper()
		u, err := url.Parse(raw)
		if err != nil {
			t.Fatal(err)
		}
		return u
	}
	first := mustParse("https://upstream.example/emby/Items/7/Images/Primary?tag=abc&maxWidth=300&quality=90&X-Emby-Token=token-a&DeviceId=device-a&SessionId=session-a&_=1700000001")
	second := mustParse("https://upstream.example/emby/Items/7/Images/Primary?tag=abc&maxWidth=1200&quality=80&X-Emby-Token=token-b&DeviceId=device-b&SessionId=session-b&timestamp=1700009999&cb=xyz")
	if imageCacheKeyFor("node", first, true) != imageCacheKeyFor("node", second, true) {
		t.Fatal("volatile client/session/cache-buster parameters still split the image cache key")
	}

	otherTag := mustParse("https://upstream.example/emby/Items/7/Images/Primary?tag=def&maxWidth=300")
	if imageCacheKeyFor("node", first, true) == imageCacheKeyFor("node", otherTag, true) {
		t.Fatal("image tag must remain part of the cache key")
	}
	decorated := mustParse("https://upstream.example/emby/Items/7/Images/Primary?tag=abc&AddPlayedIndicator=true")
	if imageCacheKeyFor("node", first, true) == imageCacheKeyFor("node", decorated, true) {
		t.Fatal("render-affecting parameters must not be folded into the plain poster entry")
	}
	// Ambiguous parameters stay in the key: if an upstream uses any of them to
	// select a different rendering, the two responses must not share an entry.
	for _, pair := range [][2]string{
		{"https://upstream.example/emby/Items/7/Images/Primary?tag=abc&t=1", "https://upstream.example/emby/Items/7/Images/Primary?tag=abc&t=2"},
		{"https://upstream.example/emby/Items/7/Images/Primary?tag=abc&version=1", "https://upstream.example/emby/Items/7/Images/Primary?tag=abc&version=2"},
		{"https://upstream.example/emby/Items/7/Images/Primary?tag=abc&userId=u1", "https://upstream.example/emby/Items/7/Images/Primary?tag=abc&userId=u2"},
		{"https://upstream.example/emby/Items/7/Images/Primary?tag=abc&blur=true", "https://upstream.example/emby/Items/7/Images/Primary?tag=abc"},
	} {
		if imageCacheKeyFor("node", mustParse(pair[0]), true) == imageCacheKeyFor("node", mustParse(pair[1]), true) {
			t.Fatalf("semantically different image requests collapsed into one key: %s vs %s", pair[0], pair[1])
		}
	}
}

func TestImageNegativeCache404And5xx(t *testing.T) {
	now := time.Now()
	cache := newImageDiskCache(t.TempDir(), time.Hour)
	cache.now = func() time.Time { return now }
	req := httptestRequest(http.MethodGet)
	key := "node\nhttps://upstream.example/emby/Items/404/Images/Primary?tag=v1"

	notFound := textResponse(http.StatusNotFound, "missing", http.Header{
		"Content-Type":  []string{"text/plain"},
		"Cache-Control": []string{"no-store"},
		"ETag":          []string{`"missing"`},
	})
	headers := cloneHeader(notFound.Header)
	headers.Set("Content-Length", "7")
	if !cache.storeNegative(req, key, notFound, headers) {
		t.Fatal("storeNegative() rejected a plain GET 404")
	}
	if !cache.hasFresh(key) {
		t.Fatal("negative entry not visible to hasFresh")
	}
	got, ok := cache.get(req, key, "", config.ProxyEnv{})
	if !ok {
		t.Fatal("negative cache entry was not served")
	}
	body, _ := io.ReadAll(got.Body)
	_ = got.Body.Close()
	if got.StatusCode != http.StatusNotFound || len(body) != 0 {
		t.Fatalf("negative hit = status %d body %q, want empty 404", got.StatusCode, body)
	}
	if got.Header.Get("Cache-Control") != "no-store" || got.Header.Get("ETag") != "" || got.Header.Get("Content-Length") != "" {
		t.Fatalf("negative hit headers leaked cache metadata: %v", got.Header)
	}
	now = now.Add(imageCacheNegativeTTL404 + time.Second)
	if _, ok := cache.get(req, key, "", config.ProxyEnv{}); ok {
		t.Fatal("404 negative entry survived its TTL")
	}

	now = time.Now()
	serverErr := textResponse(http.StatusInternalServerError, "boom", http.Header{"Content-Type": []string{"text/plain"}})
	key500 := key + "-500"
	if !cache.storeNegative(req, key500, serverErr, serverErr.Header) {
		t.Fatal("storeNegative() rejected a plain GET 500")
	}
	now = now.Add(imageCacheNegativeTTL5xx + time.Second)
	if _, ok := cache.get(req, key500, "", config.ProxyEnv{}); ok {
		t.Fatal("5xx negative entry survived its short TTL")
	}

	rangeReq := httptestRequest(http.MethodGet)
	rangeReq.Header.Set("Range", "bytes=0-10")
	if cache.storeNegative(rangeReq, key+"-range", notFound, notFound.Header) {
		t.Fatal("negative cache must skip Range requests")
	}
	postReq := httptestRequest(http.MethodPost)
	if cache.storeNegative(postReq, key+"-post", notFound, notFound.Header) {
		t.Fatal("negative cache must skip non-GET requests")
	}
	forbidden := textResponse(http.StatusForbidden, "no", http.Header{"Content-Type": []string{"text/plain"}})
	if cache.storeNegative(req, key+"-403", forbidden, forbidden.Header) {
		t.Fatal("403 must be returned as-is, not negative cached")
	}
}

func waitImageCacheFresh(t *testing.T, cache *imageDiskCache, key string) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if cache.hasFresh(key) {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("image cache entry %q was not populated in time", key)
}

func TestItemsListPrefetchesPostersAndServesThemFromCache(t *testing.T) {
	var primary101, series900, missing104 atomic.Int32
	var badQuery atomic.Value
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/emby/Users/u/Items/Latest":
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `[{"Id":"101","Name":"A","ImageTags":{"Primary":"tag101"}},{"Id":"102","Name":"B","ImageTags":{}},{"Id":"103","Name":"C","SeriesId":"900","SeriesPrimaryImageTag":"stag900"},{"Id":"104","Name":"D","ImageTags":{"Primary":"tag404"}}]`)
		case "/emby/Items/101/Images/Primary":
			primary101.Add(1)
			if r.URL.Query().Get("tag") != "tag101" || r.URL.Query().Get("maxWidth") != "720" {
				badQuery.Store(r.URL.RawQuery)
			}
			w.Header().Set("Content-Type", "image/jpeg")
			_, _ = io.WriteString(w, "IMG101")
		case "/emby/Items/900/Images/Primary":
			series900.Add(1)
			if r.URL.Query().Get("tag") != "stag900" {
				badQuery.Store(r.URL.RawQuery)
			}
			w.Header().Set("Content-Type", "image/jpeg")
			_, _ = io.WriteString(w, "IMG900")
		case "/emby/Items/104/Images/Primary":
			missing104.Add(1)
			http.Error(w, "missing", http.StatusNotFound)
		default:
			http.NotFound(w, r)
		}
	}))
	defer upstream.Close()

	ctx := context.Background()
	cwd := t.TempDir()
	store, err := storage.New(filepath.Join(cwd, "proxy.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	sys := storage.DefaultSystemConfig()
	sys.ImageCacheEnabled = true
	if err := store.SaveSystemConfig(ctx, sys); err != nil {
		t.Fatal(err)
	}
	if err := store.SaveNode(ctx, "admin", storage.Node{Name: "node", Target: upstream.URL}); err != nil {
		t.Fatal(err)
	}
	h := New(config.Config{CWD: cwd}, store, nil, logging.New("silent", false))
	defer h.CloseAllIdleConnections()

	rec := httptest.NewRecorder()
	listReq := httptest.NewRequest(http.MethodGet, "http://proxy.example/node/emby/Users/u/Items/Latest?Fields=ImageTags", nil)
	h.ServeHTTP(rec, listReq)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"Id":"101"`) || !strings.Contains(rec.Body.String(), `"Id":"104"`) {
		t.Fatalf("list response = %d %s", rec.Code, rec.Body.String())
	}
	wait := 3 * time.Second
	deadline := time.Now().Add(wait)
	for time.Now().Before(deadline) && (primary101.Load() < 1 || series900.Load() < 1 || missing104.Load() < 1) {
		time.Sleep(10 * time.Millisecond)
	}
	if primary101.Load() != 1 || series900.Load() != 1 || missing104.Load() != 1 {
		t.Fatalf("prefetch hits = (%d, %d, %d), want (1, 1, 1)", primary101.Load(), series900.Load(), missing104.Load())
	}
	if got := badQuery.Load(); got != nil {
		t.Fatalf("prefetch used wrong tag query: %v", got)
	}

	cache := h.ensureImageCache(ctx)
	if cache == nil {
		t.Fatal("image cache is not enabled")
	}
	img101, _ := url.Parse(upstream.URL + "/emby/Items/101/Images/Primary?tag=tag101")
	seriesImg, _ := url.Parse(upstream.URL + "/emby/Items/900/Images/Primary?tag=stag900")
	missingImg, _ := url.Parse(upstream.URL + "/emby/Items/104/Images/Primary?tag=tag404")
	for _, u := range []*url.URL{img101, seriesImg} {
		waitImageCacheFresh(t, cache, imageCacheKeyFor("node", u, cache.opts.UnifyVariants))
	}
	if cache.hasFresh(imageCacheKeyFor("node", missingImg, cache.opts.UnifyVariants)) {
		t.Fatal("background prefetch must not poison the shared cache with a 404")
	}

	// The client requests a larger variant with extra volatile parameters; the
	// normalized key must still hit what the prefetch stored.
	hitCtx := WithAccessLogFields(context.Background())
	hitReq := httptest.NewRequest(http.MethodGet, "http://proxy.example/node/emby/Items/101/Images/Primary?tag=tag101&maxWidth=600&quality=90&X-Emby-Token=client-token&DeviceId=dev-a&_=123", nil).WithContext(hitCtx)
	hitRec := httptest.NewRecorder()
	h.ServeHTTP(hitRec, hitReq)
	if hitRec.Code != http.StatusOK || hitRec.Body.String() != "IMG101" {
		t.Fatalf("cached poster response = %d %q", hitRec.Code, hitRec.Body.String())
	}
	if got := AccessLogFields(hitCtx)["imageCache"]; got != "hit" {
		t.Fatalf("imageCache field = %v, want hit", got)
	}
	if got := AccessLogFields(hitCtx)["imageCacheSource"]; got != "prefetch" {
		t.Fatalf("imageCacheSource = %v, want prefetch", got)
	}
	if primary101.Load() != 1 {
		t.Fatalf("client poster hit went upstream again: %d prefetch requests", primary101.Load())
	}

	// The client's own 404 is what may populate the negative cache; the next
	// identical client request is then answered locally.
	missReq := httptest.NewRequest(http.MethodGet, "http://proxy.example/node/emby/Items/104/Images/Primary?tag=tag404&maxWidth=300", nil)
	missRec := httptest.NewRecorder()
	h.ServeHTTP(missRec, missReq)
	if missRec.Code != http.StatusNotFound || missing104.Load() != 2 {
		t.Fatalf("first client negative response = %d upstream=%d, want 404 with one prefetch + one client call", missRec.Code, missing104.Load())
	}
	missAgain := httptest.NewRecorder()
	h.ServeHTTP(missAgain, httptest.NewRequest(http.MethodGet, "http://proxy.example/node/emby/Items/104/Images/Primary?tag=tag404&maxWidth=300", nil))
	if missAgain.Code != http.StatusNotFound || missing104.Load() != 2 {
		t.Fatalf("cached negative response = %d upstream=%d, want local 404", missAgain.Code, missing104.Load())
	}
	stats, err := cache.Stats(true)
	if err != nil {
		t.Fatal(err)
	}
	if stats.PrefetchStores < 2 || stats.PrefetchHits < 1 || stats.NegativeHits < 1 {
		t.Fatalf("image stats = %+v, want prefetch stores>=2 hits>=1 negativeHits>=1", stats)
	}
	if stats.PositiveHits != stats.Hits-stats.NegativeHits || stats.PositiveHitRate > stats.HitRate+0.0001 {
		t.Fatalf("positive/negative hit split inconsistent: %+v", stats)
	}
}

func TestImagePrefetchWidthTrackerAdaptsToObservedPrimaryWidths(t *testing.T) {
	t.Setenv("PROXY_IMAGE_PREFETCH_WIDTH", "")
	var tracker imageWidthTracker
	if got := tracker.prefetchWidth(); got != imagePrefetchWidthDefault {
		t.Fatalf("cold-start width = %d, want %d", got, imagePrefetchWidthDefault)
	}
	for _, width := range []int{300, 320, 340} {
		tracker.observe(width)
	}
	if got := tracker.prefetchWidth(); got != imagePrefetchWidthMin {
		t.Fatalf("small-poster width = %d, want %d", got, imagePrefetchWidthMin)
	}
	var mid imageWidthTracker
	for _, width := range []int{500, 520, 540} {
		mid.observe(width)
	}
	if got := mid.prefetchWidth(); got != imagePrefetchWidthMid {
		t.Fatalf("mid-poster width = %d, want %d", got, imagePrefetchWidthMid)
	}
	var large imageWidthTracker
	for _, width := range []int{900, 1000, 1100} {
		large.observe(width)
	}
	if got := large.prefetchWidth(); got != imagePrefetchWidthMax {
		t.Fatalf("large-poster width = %d, want %d", got, imagePrefetchWidthMax)
	}
	base, _ := url.Parse("https://upstream.example")
	u := prefetchImageURL(base, "/emby", imagePrefetchCandidate{itemID: "1", tag: "t"}, true, tracker.prefetchWidth())
	if got := u.Query().Get("maxWidth"); got != "320" {
		t.Fatalf("adaptive prefetch maxWidth = %q, want 320", got)
	}
	t.Setenv("PROXY_IMAGE_PREFETCH_WIDTH", "540")
	if got := tracker.prefetchWidth(); got != 540 {
		t.Fatalf("explicit prefetch width override = %d, want 540", got)
	}
}

func TestImagePrefetchCannotReplaceFreshClientEntryOrNegativePoisonIt(t *testing.T) {
	now := time.Now()
	cache := newImageDiskCacheWithOptions(t.TempDir(), time.Hour, imageCacheOptions{UnifyVariants: true})
	cache.now = func() time.Time { return now }
	base := "https://upstream.example/emby/Items/9/Images/Primary?tag=t"
	key := "node\n" + base + "&maxWidth=1200"
	clientURL, _ := url.Parse(base + "&maxWidth=1200")
	req := httptestRequest(http.MethodGet)
	req.URL = clientURL
	res := bytesResponse(http.StatusOK, []byte("large-client"), http.Header{"Content-Type": []string{"image/jpeg"}})
	if !cache.wrapStore(req, key, res, res.Header) {
		t.Fatal("client wrapStore rejected")
	}
	if _, err := io.Copy(io.Discard, res.Body); err != nil {
		t.Fatal(err)
	}
	_ = res.Body.Close()

	prefetchURL, _ := url.Parse(base + "&maxWidth=720")
	prefetchReq := httptestRequest(http.MethodGet)
	prefetchReq.URL = prefetchURL
	prefetchRes := bytesResponse(http.StatusOK, []byte("small-prefetch"), http.Header{"Content-Type": []string{"image/jpeg"}})
	if cache.wrapStoreFrom(imageCacheSourcePrefetch, prefetchReq, key, prefetchRes, prefetchRes.Header) {
		t.Fatal("background prefetch replaced a fresh larger client entry")
	}
	_ = prefetchRes.Body.Close()

	negative := textResponse(http.StatusNotFound, "missing", http.Header{"Content-Type": []string{"text/plain"}})
	if cache.storeNegative(prefetchReq, key, negative, negative.Header) {
		t.Fatal("404 from a larger-variant fetch poisoned the fresh positive entry")
	}
	hit, ok, meta := cache.getWithMeta(req, key, "", config.ProxyEnv{})
	if !ok {
		t.Fatal("fresh client entry disappeared after prefetch/negative attempts")
	}
	body, _ := io.ReadAll(hit.Body)
	_ = hit.Body.Close()
	if string(body) != "large-client" || meta.Source != imageCacheSourceRequest {
		t.Fatalf("hit = %q source=%q, want large-client/request", body, meta.Source)
	}
}

func TestImageCacheTagOnlyRequestUpgradesBoundedPrefetchVariant(t *testing.T) {
	now := time.Now()
	cache := newImageDiskCacheWithOptions(t.TempDir(), time.Hour, imageCacheOptions{UnifyVariants: true})
	cache.now = func() time.Time { return now }
	base := "https://upstream.example/emby/Items/10/Images/Primary?tag=t"
	prefetchURL, _ := url.Parse(base + "&maxWidth=720")
	prefetchReq := httptestRequest(http.MethodGet)
	prefetchReq.URL = prefetchURL
	res := bytesResponse(http.StatusOK, []byte("prefetch-720"), http.Header{"Content-Type": []string{"image/jpeg"}})
	key := imageCacheKeyFor("node", prefetchURL, true)
	if !cache.wrapStoreFrom(imageCacheSourcePrefetch, prefetchReq, key, res, res.Header) {
		t.Fatal("prefetch wrapStore rejected")
	}
	if _, err := io.Copy(io.Discard, res.Body); err != nil {
		t.Fatal(err)
	}
	_ = res.Body.Close()

	// A smaller bounded request is served by the 720px prefetch entry.
	smallURL, _ := url.Parse(base + "&maxWidth=400")
	smallReq := httptestRequest(http.MethodGet)
	smallReq.URL = smallURL
	if smallHit, ok, _ := cache.getWithMeta(smallReq, key, "", config.ProxyEnv{}); !ok {
		t.Fatal("400px request should hit the 720px prefetch entry")
	} else {
		_ = smallHit.Body.Close()
	}
	// Omitting every size option asks for the original; a bounded prefetch must
	// not be served as if it were the original.
	originalURL, _ := url.Parse(base)
	originalReq := httptestRequest(http.MethodGet)
	originalReq.URL = originalURL
	if _, ok, _ := cache.getWithMeta(originalReq, key, "", config.ProxyEnv{}); ok {
		t.Fatal("tag-only original request was served a bounded prefetch variant")
	}
	originalRes := bytesResponse(http.StatusOK, []byte("original"), http.Header{"Content-Type": []string{"image/jpeg"}})
	if !cache.wrapStore(originalReq, key, originalRes, originalRes.Header) {
		t.Fatal("original wrapStore rejected")
	}
	if _, err := io.Copy(io.Discard, originalRes.Body); err != nil {
		t.Fatal(err)
	}
	_ = originalRes.Body.Close()
	hit, ok, meta := cache.getWithMeta(originalReq, key, "", config.ProxyEnv{})
	if !ok {
		t.Fatal("original entry not served after upgrade")
	}
	body, _ := io.ReadAll(hit.Body)
	_ = hit.Body.Close()
	if string(body) != "original" || meta.VariantWidth != 0 || meta.Source != imageCacheSourceRequest {
		t.Fatalf("original hit = %q meta=%+v", body, meta)
	}
}
