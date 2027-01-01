package proxy

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestStreamZeroByteProbeIsServedLocallyFromCachedMetadata(t *testing.T) {
	data := make([]byte, 4096)
	for i := range data {
		data[i] = byte(i % 251)
	}
	var calls atomic.Int32
	var rangesMu sync.Mutex
	var ranges []string
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		rangesMu.Lock()
		ranges = append(ranges, r.Header.Get("Range"))
		rangesMu.Unlock()
		// Real Emby media answers often carry private/no-store and no ETag;
		// the probe cache must not depend on either.
		w.Header().Set("Cache-Control", "private, no-store")
		w.Header().Set("Content-Type", "video/mp4")
		http.ServeContent(w, r, "v.mp4", time.Time{}, bytes.NewReader(data))
	}))
	defer origin.Close()
	h := newLowMemEnv(t, origin.URL)
	defer h.CloseAllIdleConnections()

	do := func(rangeHeader, identity string) (*httptest.ResponseRecorder, map[string]any) {
		t.Helper()
		ctx := WithAccessLogFields(context.Background())
		req := httptest.NewRequest(http.MethodGet, "http://proxy.example/lowmem/emby/videos/1/stream.mp4", nil).WithContext(ctx)
		if rangeHeader != "" {
			req.Header.Set("Range", rangeHeader)
		}
		if identity != "" {
			req.Header.Set("Authorization", identity)
		}
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return rec, AccessLogFields(ctx)
	}

	// A normal playback open (bytes=0-) learns total length, headers and byte 0.
	first, fields := do("bytes=0-", "Bearer identity-a")
	if first.Code != http.StatusPartialContent || !bytes.Equal(first.Body.Bytes(), data) {
		t.Fatalf("initial stream = %d len=%d", first.Code, first.Body.Len())
	}
	if calls.Load() != 1 || fields["streamProbe"] != nil {
		t.Fatalf("initial stream calls=%d fields=%v", calls.Load(), fields)
	}

	// The player's bytes=0-0 probe is answered locally.
	probe, fields := do("bytes=0-0", "Bearer identity-a")
	if probe.Code != http.StatusPartialContent || probe.Body.Len() != 1 || probe.Body.Bytes()[0] != data[0] {
		t.Fatalf("local probe = %d %x", probe.Code, probe.Body.Bytes())
	}
	if got, want := probe.Header().Get("Content-Range"), fmt.Sprintf("bytes 0-0/%d", len(data)); got != want {
		t.Fatalf("Content-Range = %q, want %q", got, want)
	}
	if probe.Header().Get("Content-Length") != "1" || probe.Header().Get("Accept-Ranges") != "bytes" || probe.Header().Get("Content-Type") != "video/mp4" {
		t.Fatalf("local probe headers = %v", probe.Header())
	}
	if fields["streamProbe"] != "local" {
		t.Fatalf("streamProbe field = %v, want local", fields["streamProbe"])
	}
	if calls.Load() != 1 {
		t.Fatalf("local probe went upstream: calls=%d", calls.Load())
	}

	// A second probe from the same identity is also local.
	again, _ := do("bytes=0-0", "Bearer identity-a")
	if again.Code != http.StatusPartialContent || again.Body.Len() != 1 || calls.Load() != 1 {
		t.Fatalf("second local probe = %d len=%d calls=%d", again.Code, again.Body.Len(), calls.Load())
	}

	// A different credential has a different cache key and must not inherit
	// another identity's cached media metadata.
	other, fields := do("bytes=0-0", "Bearer identity-b")
	if other.Code != http.StatusPartialContent || other.Body.Len() != 1 || calls.Load() != 2 || fields["streamProbe"] != nil {
		t.Fatalf("other identity probe = %d len=%d calls=%d fields=%v", other.Code, other.Body.Len(), calls.Load(), fields)
	}

	// Only the exact 0-0 range is synthesized.
	two, fields := do("bytes=0-1", "Bearer identity-a")
	if two.Code != http.StatusPartialContent || two.Body.Len() != 2 || calls.Load() != 3 || fields["streamProbe"] != nil {
		t.Fatalf("bytes=0-1 = %d len=%d calls=%d fields=%v", two.Code, two.Body.Len(), calls.Load(), fields)
	}
	rangesMu.Lock()
	gotRanges := append([]string(nil), ranges...)
	rangesMu.Unlock()
	// The third read (bytes=0-1) reuses the cached first byte through hotCache
	// and asks the upstream only for the remaining validation tail byte.
	wantRanges := []string{"bytes=0-", "bytes=0-0", "bytes=1-1"}
	if len(gotRanges) != len(wantRanges) {
		t.Fatalf("upstream ranges = %v, want %v", gotRanges, wantRanges)
	}
	for i := range wantRanges {
		if gotRanges[i] != wantRanges[i] {
			t.Fatalf("upstream ranges = %v, want %v", gotRanges, wantRanges)
		}
	}
}

func TestStreamProbeLearnsFirstByteFromInitialZeroByteProbe(t *testing.T) {
	data := []byte("0123456789")
	var calls atomic.Int32
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.Header().Set("Content-Type", "video/mp4")
		http.ServeContent(w, r, "v.mp4", time.Time{}, bytes.NewReader(data))
	}))
	defer origin.Close()
	h := newLowMemEnv(t, origin.URL)
	defer h.CloseAllIdleConnections()

	do := func() (*httptest.ResponseRecorder, map[string]any) {
		ctx := WithAccessLogFields(context.Background())
		req := httptest.NewRequest(http.MethodGet, "http://proxy.example/lowmem/emby/videos/2/original.mp4", nil).WithContext(ctx)
		req.Header.Set("Range", "bytes=0-0")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return rec, AccessLogFields(ctx)
	}
	first, _ := do()
	if first.Code != http.StatusPartialContent || first.Body.String() != "0" || first.Header().Get("Content-Range") != "bytes 0-0/"+strconv.Itoa(len(data)) {
		t.Fatalf("first probe = %d %q %v", first.Code, first.Body.String(), first.Header())
	}
	second, fields := do()
	if second.Code != http.StatusPartialContent || second.Body.String() != "0" || calls.Load() != 1 || fields["streamProbe"] != "local" {
		t.Fatalf("second probe = %d %q calls=%d fields=%v", second.Code, second.Body.String(), calls.Load(), fields)
	}
}
