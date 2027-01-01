package proxy

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"embyproxy/internal/config"
	"embyproxy/internal/storage"
)

func TestAPISWRMissFreshStaleAndBackgroundRefresh(t *testing.T) {
	h := newProxyTestHandler(t, storage.Node{})
	defer h.CloseAllIdleConnections()
	now := time.Now()
	h.swr = newAPISWRCacheFromEnv()
	h.swr.now = func() time.Time { return now }
	var calls atomic.Int32
	h.noRedirectClient = &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		n := calls.Add(1)
		body := fmt.Sprintf(`[{"Id":"v%d"}]`, n)
		return bytesResponse(http.StatusOK, []byte(body), http.Header{"Content-Type": []string{"application/json"}}), nil
	})}
	do := func(auth string) (*httptest.ResponseRecorder, map[string]any) {
		t.Helper()
		ctx := WithAccessLogFields(context.Background())
		req := httptest.NewRequest(http.MethodGet, "https://proxy.example/node/secret/emby/Users/u/Items/Latest?Limit=2&Fields=ImageTags", nil).WithContext(ctx)
		req.Header.Set("Authorization", auth)
		req.Header.Set("X-Emby-Device-Id", "device-1")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return rec, AccessLogFields(ctx)
	}

	first, fields := do("Bearer user-a")
	if first.Code != http.StatusOK || first.Body.String() != `[{"Id":"v1"}]` || fields["apiCache"] != "miss" || calls.Load() != 1 {
		t.Fatalf("first = %d %q fields=%v calls=%d", first.Code, first.Body.String(), fields, calls.Load())
	}
	second, fields := do("Bearer user-a")
	if second.Code != http.StatusOK || second.Body.String() != `[{"Id":"v1"}]` || fields["apiCache"] != "fresh" || calls.Load() != 1 {
		t.Fatalf("fresh hit = %d %q fields=%v calls=%d", second.Code, second.Body.String(), fields, calls.Load())
	}

	// Past the fresh window but inside the stale window: serve old bytes now,
	// refresh upstream in the background.
	now = now.Add(h.swr.fresh + time.Second)
	stale, fields := do("Bearer user-a")
	if stale.Code != http.StatusOK || stale.Body.String() != `[{"Id":"v1"}]` || fields["apiCache"] != "stale" {
		t.Fatalf("stale hit = %d %q fields=%v", stale.Code, stale.Body.String(), fields)
	}
	h.swrRefreshWG.Wait()
	if calls.Load() != 2 {
		t.Fatalf("upstream calls after refresh = %d, want 2", calls.Load())
	}
	refreshed, fields := do("Bearer user-a")
	if refreshed.Code != http.StatusOK || refreshed.Body.String() != `[{"Id":"v2"}]` || fields["apiCache"] != "fresh" {
		t.Fatalf("refreshed = %d %q fields=%v", refreshed.Code, refreshed.Body.String(), fields)
	}

	// A different credential must have its own cache entry.
	other, fields := do("Bearer user-b")
	if other.Code != http.StatusOK || other.Body.String() != `[{"Id":"v3"}]` || fields["apiCache"] != "miss" || calls.Load() != 3 {
		t.Fatalf("other identity = %d %q fields=%v calls=%d", other.Code, other.Body.String(), fields, calls.Load())
	}
}

func TestAPISWRDisabledAndBoundedConfig(t *testing.T) {
	t.Setenv("PROXY_API_SWR_FRESH_SEC", "0")
	if c := newAPISWRCacheFromEnv(); c != nil {
		t.Fatal("PROXY_API_SWR_FRESH_SEC=0 must disable the SWR cache")
	}
	t.Setenv("PROXY_API_SWR_FRESH_SEC", "1")
	t.Setenv("PROXY_API_SWR_STALE_SEC", "999999")
	c := newAPISWRCacheFromEnv()
	if c == nil || c.fresh != 5*time.Second || c.stale != 6*time.Hour {
		t.Fatalf("config = %+v, want clamped fresh=5s stale=6h", c)
	}
}

func TestAPISWRServesStaleWhenRefreshFails(t *testing.T) {
	h := newProxyTestHandler(t, storage.Node{})
	defer h.CloseAllIdleConnections()
	now := time.Now()
	h.swr = newAPISWRCacheFromEnv()
	h.swr.now = func() time.Time { return now }
	var calls atomic.Int32
	h.noRedirectClient = &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		if calls.Add(1) == 1 {
			return bytesResponse(http.StatusOK, []byte(`[{"Id":"original"}]`), http.Header{"Content-Type": []string{"application/json"}}), nil
		}
		return nil, errors.New("upstream down during refresh")
	})}
	do := func() (*httptest.ResponseRecorder, map[string]any) {
		ctx := WithAccessLogFields(context.Background())
		req := httptest.NewRequest(http.MethodGet, "https://proxy.example/node/secret/emby/Users/u/Items/Resume", nil).WithContext(ctx)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return rec, AccessLogFields(ctx)
	}
	if rec, _ := do(); rec.Code != http.StatusOK {
		t.Fatalf("first status = %d", rec.Code)
	}
	now = now.Add(h.swr.fresh + time.Second)
	stale, fields := do()
	if stale.Code != http.StatusOK || stale.Body.String() != `[{"Id":"original"}]` || fields["apiCache"] != "stale" {
		t.Fatalf("stale fallback = %d %q %v", stale.Code, stale.Body.String(), fields)
	}
	h.swrRefreshWG.Wait()
	again, fields := do()
	h.swrRefreshWG.Wait()
	// The stale copy is still served, and this new request retries the failed
	// background refresh once (initial + failed refresh + this retry = 3).
	if again.Code != http.StatusOK || again.Body.String() != `[{"Id":"original"}]` || fields["apiCache"] != "stale" || calls.Load() != 3 {
		t.Fatalf("after failed refresh = %d %q %v calls=%d", again.Code, again.Body.String(), fields, calls.Load())
	}
}

func TestAbortedAPIGetRetriesInBackgroundAndWarmsSWR(t *testing.T) {
	h := newProxyTestHandler(t, storage.Node{})
	defer h.CloseAllIdleConnections()
	firstStarted := make(chan struct{})
	var calls atomic.Int32
	h.noRedirectClient = &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		if calls.Add(1) == 1 {
			close(firstStarted)
			<-req.Context().Done()
			return nil, req.Context().Err()
		}
		if req.Context().Err() != nil {
			return nil, req.Context().Err()
		}
		return bytesResponse(http.StatusOK, []byte(`[{"Id":"warmed"}]`), http.Header{"Content-Type": []string{"application/json"}}), nil
	})}
	url := "https://proxy.example/node/secret/emby/Users/u/Items/Latest?Limit=5"
	ctx, cancel := context.WithCancel(WithAccessLogFields(context.Background()))
	req := httptest.NewRequest(http.MethodGet, url, nil).WithContext(ctx)
	req.Header.Set("Authorization", "Bearer warm-identity")
	node := storage.Node{Name: "node", Secret: "secret", Target: "https://upstream.example"}
	parsed := parsedRoute{Name: "node", Secret: "secret", Path: "/emby/Users/u/Items/Latest"}
	result := make(chan error, 1)
	go func() {
		_, err := h.handleNode(ctx, req, node, parsed, nil, config.ProxyEnv{})
		result <- err
	}()
	select {
	case <-firstStarted:
	case <-time.After(time.Second):
		t.Fatal("first API attempt never reached upstream")
	}
	cancel()
	select {
	case err := <-result:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("handleNode() error = %v, want context canceled", err)
		}
	case <-time.After(time.Second):
		t.Fatal("handleNode did not return after cancellation")
	}
	h.retryWarmWG.Wait()
	if calls.Load() != 2 {
		t.Fatalf("API upstream calls = %d, want 2 (canceled attempt + detached retry)", calls.Load())
	}

	hitCtx := WithAccessLogFields(context.Background())
	hitReq := httptest.NewRequest(http.MethodGet, url, nil).WithContext(hitCtx)
	hitReq.Header.Set("Authorization", "Bearer warm-identity")
	hitRec := httptest.NewRecorder()
	h.ServeHTTP(hitRec, hitReq)
	if hitRec.Code != http.StatusOK || !strings.Contains(hitRec.Body.String(), `"Id":"warmed"`) {
		t.Fatalf("next API request = %d %q", hitRec.Code, hitRec.Body.String())
	}
	if got := AccessLogFields(hitCtx)["apiCache"]; got != "fresh" {
		t.Fatalf("apiCache = %v, want fresh from aborted-request retry", got)
	}
	if calls.Load() != 2 {
		t.Fatalf("cached API hit went upstream: calls=%d", calls.Load())
	}
}

func TestAPISWRInvalidatedByProgressAndFavoriteMutations(t *testing.T) {
	h := newProxyTestHandler(t, storage.Node{})
	defer h.CloseAllIdleConnections()
	h.swr = newAPISWRCacheFromEnv()
	h.swr.now = time.Now
	var listCalls atomic.Int32
	h.noRedirectClient = &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		if req.Method != http.MethodGet {
			return textResponse(http.StatusNoContent, "", nil), nil
		}
		n := listCalls.Add(1)
		body := fmt.Sprintf(`[{"Id":"%s-%d"}]`, req.URL.Path, n)
		return bytesResponse(http.StatusOK, []byte(body), http.Header{"Content-Type": []string{"application/json"}}), nil
	})}
	h.playbackActionClient = &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		return textResponse(http.StatusNoContent, "", nil), nil
	})}
	do := func(method, path, auth, body string) (*httptest.ResponseRecorder, map[string]any) {
		t.Helper()
		ctx := WithAccessLogFields(context.Background())
		var reader *strings.Reader
		if body != "" {
			reader = strings.NewReader(body)
		} else {
			reader = strings.NewReader("")
		}
		req := httptest.NewRequest(method, "https://proxy.example/node/secret"+path, reader).WithContext(ctx)
		req.Header.Set("Authorization", auth)
		if body != "" {
			req.Header.Set("Content-Type", "application/json")
		}
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return rec, AccessLogFields(ctx)
	}

	if rec, _ := do(http.MethodGet, "/emby/Users/u/Items/Latest?Limit=2", "Bearer user-a", ""); rec.Code != http.StatusOK {
		t.Fatalf("Latest A miss = %d", rec.Code)
	}
	if rec, _ := do(http.MethodGet, "/emby/Users/u/Items/Resume?Limit=2", "Bearer user-a", ""); rec.Code != http.StatusOK {
		t.Fatalf("Resume A miss = %d", rec.Code)
	}
	if rec, _ := do(http.MethodGet, "/emby/Users/u2/Items/Latest?Limit=2", "Bearer user-b", ""); rec.Code != http.StatusOK {
		t.Fatalf("Latest B miss = %d", rec.Code)
	}
	if listCalls.Load() != 3 {
		t.Fatalf("initial list calls = %d, want 3", listCalls.Load())
	}

	// Progress only invalidates Resume/NextUp; Latest stays hot.
	if rec, _ := do(http.MethodPost, "/emby/Sessions/Playing/Progress", "Bearer user-a", `{"PlaySessionId":"play-1","PositionTicks":1000}`); rec.Code != http.StatusNoContent {
		t.Fatalf("progress status = %d", rec.Code)
	}
	h.progressAsyncWG.Wait()
	if rec, fields := do(http.MethodGet, "/emby/Users/u/Items/Latest?Limit=2", "Bearer user-a", ""); rec.Code != http.StatusOK || fields["apiCache"] != "fresh" || listCalls.Load() != 3 {
		t.Fatalf("Latest A after progress = %d fields=%v calls=%d", rec.Code, fields, listCalls.Load())
	}
	if rec, fields := do(http.MethodGet, "/emby/Users/u/Items/Resume?Limit=2", "Bearer user-a", ""); rec.Code != http.StatusOK || fields["apiCache"] != "miss" || listCalls.Load() != 4 {
		t.Fatalf("Resume A after progress = %d fields=%v calls=%d", rec.Code, fields, listCalls.Load())
	}

	// Favourite mutation invalidates every list kind of user u, but not user u2.
	if rec, _ := do(http.MethodPost, "/emby/Users/u/FavoriteItems/123", "Bearer user-a", ""); rec.Code != http.StatusNoContent {
		t.Fatalf("favorite mutation status = %d", rec.Code)
	}
	if rec, fields := do(http.MethodGet, "/emby/Users/u/Items/Latest?Limit=2", "Bearer user-a", ""); rec.Code != http.StatusOK || fields["apiCache"] != "miss" || listCalls.Load() != 5 {
		t.Fatalf("Latest A after favorite = %d fields=%v calls=%d", rec.Code, fields, listCalls.Load())
	}
	if rec, fields := do(http.MethodGet, "/emby/Users/u/Items/Resume?Limit=2", "Bearer user-a", ""); rec.Code != http.StatusOK || fields["apiCache"] != "miss" || listCalls.Load() != 6 {
		t.Fatalf("Resume A after favorite = %d fields=%v calls=%d", rec.Code, fields, listCalls.Load())
	}
	if rec, fields := do(http.MethodGet, "/emby/Users/u2/Items/Latest?Limit=2", "Bearer user-b", ""); rec.Code != http.StatusOK || fields["apiCache"] != "fresh" || listCalls.Load() != 6 {
		t.Fatalf("Latest B should stay cached = %d fields=%v calls=%d", rec.Code, fields, listCalls.Load())
	}
}

func TestAPISWRInvalidationDiscardsInFlightRefresh(t *testing.T) {
	c := newAPISWRCacheFromEnv()
	if c == nil {
		t.Fatal("SWR cache disabled by test environment")
	}
	now := time.Now()
	c.now = func() time.Time { return now }
	meta := apiSWRMeta{Node: "node", UserID: "u", Identity: "token-a", Kind: "latest"}
	headers := http.Header{"Content-Type": []string{"application/json"}}
	key := "latest-key"
	epoch := c.nodeEpochValue("node")
	if !c.storeAtEpoch(key, epoch, meta, http.StatusOK, headers, []byte(`[{"Id":"v1"}]`)) {
		t.Fatal("initial store rejected")
	}
	now = now.Add(c.fresh + time.Second)
	entry, state, refresh := c.lookup(key)
	if state != "stale" || !refresh || len(entry.Body) == 0 {
		t.Fatalf("lookup = state %q refresh %t", state, refresh)
	}
	oldEpoch := c.nodeEpochValue("node")
	if removed := c.invalidate("node", apiSWRMeta{Node: "node", UserID: "u", Identity: "token-a"}, nil); removed != 1 {
		t.Fatalf("invalidated entries = %d, want 1", removed)
	}
	if c.storeAtEpoch(key, oldEpoch, meta, http.StatusOK, headers, []byte(`[{"Id":"stale-refresh"}]`)) {
		t.Fatal("refresh started before invalidation repopulated the cache")
	}
	if _, state, _ := c.lookup(key); state != "miss" {
		t.Fatalf("entry after invalidate = %q, want miss", state)
	}
	newEpoch := c.nodeEpochValue("node")
	if newEpoch == oldEpoch {
		t.Fatal("invalidation did not bump the node epoch")
	}
	if !c.storeAtEpoch(key, newEpoch, meta, http.StatusOK, headers, []byte(`[{"Id":"v2"}]`)) {
		t.Fatal("post-invalidation store rejected")
	}
}

func TestAPISWRAnonymousMutationDoesNotFlushAllEntries(t *testing.T) {
	c := newAPISWRCacheFromEnv()
	if c == nil {
		t.Fatal("SWR cache disabled by test environment")
	}
	meta := apiSWRMeta{Node: "node", UserID: "u", Identity: "token-a", Kind: "latest"}
	headers := http.Header{"Content-Type": []string{"application/json"}}
	key := "latest-key"
	if !c.storeAtEpoch(key, c.nodeEpochValue("node"), meta, http.StatusOK, headers, []byte(`[{"Id":"v1"}]`)) {
		t.Fatal("initial store rejected")
	}
	if removed := c.invalidate("node", apiSWRMeta{Node: "node"}, nil); removed != 0 {
		t.Fatalf("anonymous mutation removed %d entries, want 0", removed)
	}
	if _, state, _ := c.lookup(key); state != "fresh" {
		t.Fatalf("entry state after anonymous mutation = %q, want fresh", state)
	}
}

func TestAPISWRIdentityNormalizesTokenAcrossHeaderAndQuery(t *testing.T) {
	makeReq := func(header, value string) *http.Request {
		req := httptest.NewRequest(http.MethodGet, "https://proxy.example/node/emby/Users/u/Items/Latest", nil)
		if header == "query" {
			q := req.URL.Query()
			q.Set(value, "same-token")
			req.URL.RawQuery = q.Encode()
		} else {
			req.Header.Set(header, value)
		}
		return req
	}
	want := apiSWRIdentity(makeReq("X-Emby-Token", "same-token"))
	if want == "" {
		t.Fatal("token header produced empty identity")
	}
	cases := []*http.Request{
		makeReq("query", "api_key"),
		makeReq("Authorization", "Bearer same-token"),
		makeReq("X-Emby-Authorization", `MediaBrowser Client="EmbyProxy", Device="test", Token="same-token", Version="1.0"`),
	}
	for i, req := range cases {
		if got := apiSWRIdentity(req); got != want {
			t.Fatalf("case %d identity mismatch: got %q want %q", i, got, want)
		}
	}
	other := apiSWRIdentity(makeReq("X-Emby-Token", "other-token"))
	if other == want {
		t.Fatal("different tokens produced the same identity hash")
	}
}

func TestAPISWRProgressInvalidatesAgainAfterAsyncUpstreamSuccess(t *testing.T) {
	h := newProxyTestHandler(t, storage.Node{})
	defer h.CloseAllIdleConnections()
	h.swr = newAPISWRCacheFromEnv()
	h.swr.now = time.Now
	var listCalls atomic.Int32
	h.noRedirectClient = &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		n := listCalls.Add(1)
		body := fmt.Sprintf(`[{"Id":"v%d"}]`, n)
		return bytesResponse(http.StatusOK, []byte(body), http.Header{"Content-Type": []string{"application/json"}}), nil
	})}
	started := make(chan struct{})
	release := make(chan struct{})
	h.playbackActionClient = &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		close(started)
		<-release
		return textResponse(http.StatusNoContent, "", nil), nil
	})}
	do := func(method, path, body string) (*httptest.ResponseRecorder, map[string]any) {
		t.Helper()
		ctx := WithAccessLogFields(context.Background())
		req := httptest.NewRequest(method, "https://proxy.example/node/secret"+path, strings.NewReader(body)).WithContext(ctx)
		req.Header.Set("Authorization", "Bearer user-a")
		if body != "" {
			req.Header.Set("Content-Type", "application/json")
		}
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return rec, AccessLogFields(ctx)
	}
	const resumePath = "/emby/Users/u/Items/Resume?Limit=2"
	if rec, _ := do(http.MethodGet, resumePath, ""); rec.Code != http.StatusOK || rec.Body.String() != `[{"Id":"v1"}]` {
		t.Fatalf("initial resume = %d %q", rec.Code, rec.Body.String())
	}
	if rec, _ := do(http.MethodPost, "/emby/Sessions/Playing/Progress", `{"PlaySessionId":"play-1","PositionTicks":100}`); rec.Code != http.StatusNoContent {
		t.Fatalf("progress status = %d", rec.Code)
	}
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("progress async forward never reached upstream")
	}
	// A GET during the async window legitimately refetches upstream and caches
	// what upstream still reports before the progress is applied.
	if rec, fields := do(http.MethodGet, resumePath, ""); rec.Code != http.StatusOK || fields["apiCache"] != "miss" || rec.Body.String() != `[{"Id":"v2"}]` {
		t.Fatalf("resume during progress window = %d %q %v", rec.Code, rec.Body.String(), fields)
	}
	close(release)
	h.progressAsyncWG.Wait()
	// Upstream accepted the progress; the entry cached during the window must
	// have been invalidated again, not served for the next 30s.
	rec, fields := do(http.MethodGet, resumePath, "")
	if rec.Code != http.StatusOK || fields["apiCache"] != "miss" || rec.Body.String() != `[{"id":"v3"}]` && rec.Body.String() != `[{"Id":"v3"}]` {
		t.Fatalf("resume after progress success = %d %q fields=%v", rec.Code, rec.Body.String(), fields)
	}
	if listCalls.Load() != 3 {
		t.Fatalf("list upstream calls = %d, want 3", listCalls.Load())
	}
}
