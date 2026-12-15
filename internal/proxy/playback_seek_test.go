package proxy

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
)

// A player first probes a bounded span, then continues at the same point.
// Rotating redirect destinations make a shifted revalidation pay for a second
// redirect chain. A slow body must also be distinguishable from a slow header.
func TestPlaybackOpenSeekAfterProbe(t *testing.T) {
	const start = 5<<20 + 123
	const probe = 128 << 10
	data := make([]byte, 9<<20)
	for i := range data {
		data[i] = byte((i*37 + i/127) % 251)
	}
	probeRange := fmt.Sprintf("bytes=%d-%d", start, start+probe-1)
	seekRange := fmt.Sprintf("bytes=%d-", start)
	for _, mode := range []string{"rotating", "slow-body", "plain"} {
		t.Run(mode, func(t *testing.T) {
			t.Setenv("PROXY_HOT_CACHE_MB", "8")
			var calls, redirects atomic.Int32
			origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if mode == "rotating" && r.URL.Path != "/media.mp4" {
					http.Redirect(w, r, fmt.Sprintf("/media.mp4?rev=%d", redirects.Add(1)), http.StatusFound)
					return
				}
				want := probeRange
				if calls.Add(1) > 1 {
					want = seekRange
				}
				if rg := r.Header.Get("Range"); rg != want || r.Header.Get("If-Range") != "" {
					t.Errorf("unexpected request range=%q if-range=%q", rg, r.Header.Get("If-Range"))
				}
				if mode != "rotating" && (r.URL.Query().Get("StartTimeTicks") != "1234500000" || r.URL.Query().Get("AudioStreamIndex") != "2") {
					t.Error("seek position or audio track changed")
				}
				w.Header().Set("Content-Type", "video/mp4")
				w.Header().Set("ETag", `"v1"`)
				if mode == "slow-body" && want == seekRange {
					// This delay affects even an unshifted request. It must be
					// visible separately from the first byte in the access log.
					w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, len(data)-1, len(data)))
					w.Header().Set("Content-Length", fmt.Sprint(len(data)-start))
					w.WriteHeader(206)
					_, _ = w.Write(data[start : start+probe])
					w.(http.Flusher).Flush()
					select {
					case <-time.After(350 * time.Millisecond):
					case <-r.Context().Done():
						return
					}
					_, _ = w.Write(data[start+probe:])
					return
				}
				http.ServeContent(w, r, "media.mp4", time.Time{}, bytes.NewReader(data))
			}))
			defer origin.Close()
			h := newLowMemEnv(t, origin.URL)
			defer h.CloseAllIdleConnections()
			get := func(rg string) (*httptest.ResponseRecorder, map[string]any) {
				ctx := WithAccessLogFields(context.Background())
				req := httptest.NewRequestWithContext(ctx, "GET", latencyStreamPath+"?Static=true&StartTimeTicks=1234500000&AudioStreamIndex=2", nil)
				req.Header.Set("Range", rg)
				req.Header.Set("User-Agent", "Flow TV")
				w := httptest.NewRecorder()
				h.ServeHTTP(w, req)
				return w, AccessLogFields(ctx)
			}
			w, fields := get(probeRange)
			if w.Code != 206 || fields["hotCache"] != "miss" || !bytes.Equal(w.Body.Bytes(), data[start:start+probe]) {
				t.Fatalf("probe: status=%d fields=%v", w.Code, fields)
			}
			prevRedirects := redirects.Load()
			started := time.Now()
			w, fields = get(seekRange)
			t.Logf("media GETs=%d redirects=%d elapsed=%v fields=%v", calls.Load()-1, redirects.Load()-prevRedirects, time.Since(started), fields)
			if mode == "slow-body" {
				if ms, _ := fields["startupReadWaitMs"].(int64); ms < 250 || fields["startupReadAfterBytes"] != int64(probe) {
					t.Errorf("delayed body not accounted for: %v", fields)
				}
			}
			if w.Code != 206 || w.Header().Get("Content-Range") != fmt.Sprintf("bytes %d-%d/%d", start, len(data)-1, len(data)) || !bytes.Equal(w.Body.Bytes(), data[start:]) {
				t.Fatal("invalid seek response")
			}
			if calls.Load() != 2 || fields["hotCache"] != "seek-pass" || (mode == "rotating" && redirects.Load()-prevRedirects != 1) {
				t.Error("open seek was shifted or re-fetched")
			}
		})
	}
}

func TestPlaybackOpenSeekIdleResume(t *testing.T) {
	t.Setenv("PROXY_HOT_CACHE_MB", "1")
	t.Setenv("PROXY_RESUME_IDLE_MS", "500")
	var calls atomic.Int32
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "video/mp4")
		w.Header().Set("ETag", `"v1"`)
		if calls.Add(1) == 1 {
			if r.Header.Get("Range") != "bytes=1000-" || r.Header.Get("If-Range") != "" {
				t.Error("initial seek must be unchanged")
			}
			w.Header().Set("Content-Length", "8")
			w.Header().Set("Content-Range", "bytes 1000-1007/1008")
			w.WriteHeader(206)
			_, _ = w.Write([]byte("abc"))
			w.(http.Flusher).Flush()
			select {
			case <-r.Context().Done():
			case <-time.After(3 * time.Second):
				t.Error("stalled request not canceled")
			}
			return
		}
		if r.Header.Get("Range") != "bytes=1003-1007" || r.Header.Get("If-Range") != `"v1"` {
			t.Error("recovery offset or validator changed")
		}
		w.Header().Set("Content-Range", "bytes 1003-1007/1008")
		w.WriteHeader(206)
		_, _ = w.Write([]byte("defgh"))
	}))
	defer origin.Close()
	h := newLowMemEnv(t, origin.URL)
	defer h.CloseAllIdleConnections()
	w, fields := hotGet(h, "bytes=1000-", "one")
	t.Logf("seek recovery: %v", fields)
	if w.Code != 206 || w.Body.String() != "abcdefgh" || calls.Load() != 2 || fields["streamResumeFrom"] != int64(1003) || fields["startupReadAfterBytes"] != int64(3) {
		t.Fatalf("status=%d body=%q fields=%v", w.Code, w.Body.String(), fields)
	}
}
