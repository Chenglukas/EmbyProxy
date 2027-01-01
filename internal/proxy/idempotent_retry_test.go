package proxy

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"embyproxy/internal/config"
	"embyproxy/internal/storage"
)

func TestIdempotentGetRetriesOnceAfterTransportError(t *testing.T) {
	h := newProxyTestHandler(t, storage.Node{})
	defer h.CloseAllIdleConnections()
	var calls atomic.Int32
	firstCanceled := make(chan struct{}, 1)
	h.noRedirectClient = &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		if calls.Add(1) == 1 {
			firstCanceled <- struct{}{}
			return nil, context.Canceled
		}
		if req.Context().Err() != nil {
			t.Errorf("retry context already canceled: %v", req.Context().Err())
		}
		return bytesResponse(http.StatusOK, []byte(`[{"Id":"1"}]`), http.Header{"Content-Type": []string{"application/json"}}), nil
	})}
	ctx := WithAccessLogFields(context.Background())
	req := httptest.NewRequest(http.MethodGet, "https://proxy.example/node/secret/emby/Users/u/Items?Limit=1", nil).WithContext(ctx)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || rec.Body.String() != `[{"Id":"1"}]` {
		t.Fatalf("response = %d %q, want retried 200 body", rec.Code, rec.Body.String())
	}
	if calls.Load() != 2 {
		t.Fatalf("upstream calls = %d, want exactly 2 (initial + one retry)", calls.Load())
	}
	select {
	case <-firstCanceled:
	default:
		t.Fatal("first attempt did not run")
	}
	if got := AccessLogFields(ctx)["idempotentRetry"]; got != "success" {
		t.Fatalf("idempotentRetry = %v, want success", got)
	}
}

func TestIdempotentGetRetriesAtMostOnce(t *testing.T) {
	h := newProxyTestHandler(t, storage.Node{})
	defer h.CloseAllIdleConnections()
	var calls atomic.Int32
	h.noRedirectClient = &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		calls.Add(1)
		return nil, errors.New("upstream connection reset")
	})}
	ctx := WithAccessLogFields(context.Background())
	req := httptest.NewRequest(http.MethodGet, "https://proxy.example/node/secret/emby/System/Ping", nil).WithContext(ctx)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusBadGateway {
		t.Fatalf("status = %d, want 502", rec.Code)
	}
	if calls.Load() != 2 {
		t.Fatalf("upstream calls = %d, want exactly 2", calls.Load())
	}
	if got := AccessLogFields(ctx)["idempotentRetry"]; got != "failed" {
		t.Fatalf("idempotentRetry = %v, want failed", got)
	}
}

func TestIdempotentGetRetryKeepsResponseBodyAliveAfterHeaders(t *testing.T) {
	payload := make([]byte, 2<<20)
	for i := range payload {
		payload[i] = byte(i % 251)
	}
	var calls atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if calls.Add(1) == 1 {
			// Simulate a pooled/stale connection dying before any response.
			if hijacker, ok := w.(http.Hijacker); ok {
				if conn, _, err := hijacker.Hijack(); err == nil {
					_ = conn.Close()
					return
				}
			}
			http.Error(w, "first attempt failed", http.StatusBadGateway)
			return
		}
		w.Header().Set("Content-Type", "application/octet-stream")
		w.Header().Set("Content-Length", strconv.Itoa(len(payload)))
		_, _ = w.Write(payload)
	}))
	defer upstream.Close()
	h := newProxyTestHandler(t, storage.Node{Target: upstream.URL})
	defer h.CloseAllIdleConnections()
	ctx := WithAccessLogFields(context.Background())
	req := httptest.NewRequest(http.MethodGet, "https://proxy.example/node/secret/emby/System/Info", nil).WithContext(ctx)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	if rec.Body.Len() != len(payload) || !bytes.Equal(rec.Body.Bytes(), payload) {
		t.Fatalf("retried body len = %d, want %d bytes intact", rec.Body.Len(), len(payload))
	}
	if calls.Load() != 2 || AccessLogFields(ctx)["idempotentRetry"] != "success" {
		t.Fatalf("calls=%d fields=%v, want one successful retry", calls.Load(), AccessLogFields(ctx))
	}
}

func TestNonIdempotentPostIsNotRetried(t *testing.T) {
	h := newProxyTestHandler(t, storage.Node{})
	defer h.CloseAllIdleConnections()
	var calls atomic.Int32
	h.playbackActionClient = &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		calls.Add(1)
		return nil, context.Canceled
	})}
	req := httptest.NewRequest(http.MethodPost, "https://proxy.example/node/secret/emby/Items/1/PlaybackInfo", strings.NewReader(`{}`))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusBadGateway {
		t.Fatalf("status = %d, want 502", rec.Code)
	}
	if calls.Load() != 1 {
		t.Fatalf("POST upstream calls = %d, want 1 (no retry for non-idempotent requests)", calls.Load())
	}
}

func TestAbortedImageGetRetriesInBackgroundAndWarmsCache(t *testing.T) {
	h := newProxyTestHandler(t, storage.Node{})
	defer h.CloseAllIdleConnections()
	h.cfg.CWD = t.TempDir()
	sys := storage.DefaultSystemConfig()
	sys.ImageCacheEnabled = true
	if err := h.store.SaveSystemConfig(context.Background(), sys); err != nil {
		t.Fatal(err)
	}
	firstStarted := make(chan struct{})
	var calls atomic.Int32
	h.imageFollowClient = &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		if calls.Add(1) == 1 {
			close(firstStarted)
			<-req.Context().Done()
			return nil, req.Context().Err()
		}
		if req.Context().Err() != nil {
			return nil, req.Context().Err()
		}
		return bytesResponse(http.StatusOK, []byte("retry-image"), http.Header{"Content-Type": []string{"image/jpeg"}}), nil
	})}
	ctx, cancel := context.WithCancel(WithAccessLogFields(context.Background()))
	req := httptest.NewRequest(http.MethodGet, "https://proxy.example/node/secret/emby/Items/1/Images/Primary?tag=retry", nil).WithContext(ctx)
	node := storage.Node{Name: "node", Secret: "secret", Target: "https://upstream.example"}
	parsed := parsedRoute{Name: "node", Secret: "secret", Path: "/emby/Items/1/Images/Primary"}
	result := make(chan error, 1)
	go func() {
		_, err := h.handleNode(ctx, req, node, parsed, nil, config.ProxyEnv{})
		result <- err
	}()
	select {
	case <-firstStarted:
	case <-time.After(time.Second):
		t.Fatal("first image attempt never reached upstream")
	}
	cancel()
	select {
	case err := <-result:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("handleNode() error = %v, want original context canceled", err)
		}
	case <-time.After(time.Second):
		t.Fatal("handleNode did not return after cancellation")
	}
	if got := AccessLogFields(ctx)["idempotentRetry"]; got != "warm-aborted" {
		t.Fatalf("idempotentRetry = %v, want warm-aborted", got)
	}
	h.retryWarmWG.Wait()
	if calls.Load() != 2 {
		t.Fatalf("image upstream calls = %d, want 2 (canceled attempt + detached retry)", calls.Load())
	}
	imageURL, _ := url.Parse("https://upstream.example/emby/Items/1/Images/Primary?tag=retry")
	cache := h.ensureImageCache(context.Background())
	if cache == nil || !cache.hasFresh(imageCacheKeyFor("node", imageURL, cache.opts.UnifyVariants)) {
		t.Fatal("detached retry did not populate the image cache")
	}

	// The next client request is a hit and does not touch upstream again.
	hitReq := httptest.NewRequest(http.MethodGet, "https://proxy.example/node/secret/emby/Items/1/Images/Primary?tag=retry&maxWidth=500&_=999", nil)
	hitRec := httptest.NewRecorder()
	h.ServeHTTP(hitRec, hitReq)
	if hitRec.Code != http.StatusOK || hitRec.Body.String() != "retry-image" || calls.Load() != 2 {
		t.Fatalf("next image request = %d %q calls=%d, want cached 200", hitRec.Code, hitRec.Body.String(), calls.Load())
	}
}

func TestAbortedZeroByteProbeRetriesInBackgroundAndWarmsMetadata(t *testing.T) {
	h := newProxyTestHandler(t, storage.Node{})
	defer h.CloseAllIdleConnections()
	firstStarted := make(chan struct{})
	var calls atomic.Int32
	h.playbackStreamClient = &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		if calls.Add(1) == 1 {
			close(firstStarted)
			<-req.Context().Done()
			return nil, req.Context().Err()
		}
		if req.Context().Err() != nil {
			return nil, req.Context().Err()
		}
		res := bytesResponse(http.StatusPartialContent, []byte("Z"), http.Header{
			"Content-Type":   []string{"video/mp4"},
			"Content-Range":  []string{"bytes 0-0/4096"},
			"Content-Length": []string{"1"},
		})
		res.ContentLength = 1
		return res, nil
	})}
	ctx, cancel := context.WithCancel(WithAccessLogFields(context.Background()))
	req := httptest.NewRequest(http.MethodGet, "https://proxy.example/node/secret/emby/videos/1/stream.mp4", nil).WithContext(ctx)
	req.Header.Set("Range", "bytes=0-0")
	node := storage.Node{Name: "node", Secret: "secret", Target: "https://upstream.example"}
	parsed := parsedRoute{Name: "node", Secret: "secret", Path: "/emby/videos/1/stream.mp4"}
	result := make(chan error, 1)
	go func() {
		_, err := h.handleNode(ctx, req, node, parsed, nil, config.ProxyEnv{})
		result <- err
	}()
	select {
	case <-firstStarted:
	case <-time.After(time.Second):
		t.Fatal("first probe never reached upstream")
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
		t.Fatalf("probe upstream calls = %d, want 2", calls.Load())
	}

	hitCtx := WithAccessLogFields(context.Background())
	probeReq := httptest.NewRequest(http.MethodGet, "https://proxy.example/node/secret/emby/videos/1/stream.mp4", nil).WithContext(hitCtx)
	probeReq.Header.Set("Range", "bytes=0-0")
	probeRec := httptest.NewRecorder()
	h.ServeHTTP(probeRec, probeReq)
	if probeRec.Code != http.StatusPartialContent || probeRec.Body.String() != "Z" || probeRec.Header().Get("Content-Range") != "bytes 0-0/4096" {
		t.Fatalf("next probe = %d %q %v", probeRec.Code, probeRec.Body.String(), probeRec.Header())
	}
	if AccessLogFields(hitCtx)["streamProbe"] != "local" || calls.Load() != 2 {
		t.Fatalf("next probe was not served locally: fields=%v calls=%d", AccessLogFields(hitCtx), calls.Load())
	}
}
