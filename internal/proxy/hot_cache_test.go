package proxy

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func hotGet(h *Handler, rg, identity string) (*httptest.ResponseRecorder, map[string]any) {
	ctx := WithAccessLogFields(context.Background())
	r := httptest.NewRequestWithContext(ctx, "GET", latencyStreamPath, nil)
	r.Header.Set("Authorization", identity)
	if rg != "" {
		r.Header.Set("Range", rg)
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	return w, AccessLogFields(ctx)
}

func TestHotCachePlayback(t *testing.T) {
	t.Setenv("PROXY_HOT_CACHE_MB", "16")
	data := make([]byte, 12<<20)
	for i := range data {
		data[i] = byte((i*37 + i/127) % 251)
	}
	var transferred atomic.Int64
	var calls atomic.Int32
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.Header().Set("ETag", `"video-1"`)
		w.Header().Set("Content-Type", "video/mp4")
		http.ServeContent(&hotCounter{w, &transferred}, r, "v.mp4", time.Time{}, bytes.NewReader(data))
	}))
	defer origin.Close()
	h := newLowMemEnv(t, origin.URL)
	defer h.CloseAllIdleConnections()
	for i, tc := range []struct {
		rg, id            string
		start, end, saved int
	}{
		{"bytes=0-131071", "one", 0, 131071, 0},
		{"bytes=0-131071", "one", 0, 131071, 131071},
		{"bytes=100-200000", "one", 100, 200000, 131072 - 100},
		{"bytes=0-999", "two", 0, 999, 0},
		{"bytes=0-", "one", 0, len(data) - 1, 200001},
		{"bytes=-65536", "one", len(data) - 65536, len(data) - 1, 65535},
		{"bytes=6291457-6391456", "one", 6291457, 6391456, 0},
		{"bytes=6291457-6391456", "one", 6291457, 6391456, 99999},
	} {
		w, f := hotGet(h, tc.rg, tc.id)
		want := data[tc.start : tc.end+1]
		if w.Code != 206 || w.Header().Get("Content-Range") != fmt.Sprintf("bytes %d-%d/%d", tc.start, tc.end, len(data)) || w.Header().Get("Content-Length") != fmt.Sprint(len(want)) || !bytes.Equal(w.Body.Bytes(), want) {
			t.Fatalf("%s: %d %v bytes=%d", tc.rg, w.Code, w.Header(), w.Body.Len())
		}
		got := transferred.Swap(0)
		if got != int64(len(want)-tc.saved) || calls.Load() != int32(i+1) {
			t.Fatalf("%s: upstream=%d calls=%d fields=%v", tc.rg, got, calls.Load(), f)
		}
		t.Logf("%s upstream=%d client=%d cache=%v", tc.rg, got, len(want), f["hotCache"])
		if n, _ := StreamBudget(); n != 0 {
			t.Fatalf("reserved=%d", n)
		}
	}
}

type hotCounter struct {
	http.ResponseWriter
	count *atomic.Int64
}

func (w *hotCounter) Write(p []byte) (int, error) {
	w.count.Add(int64(len(p)))
	return w.ResponseWriter.Write(p)
}

func TestHotCacheRevalidate(t *testing.T) {
	t.Setenv("PROXY_HOT_CACHE_MB", "1")
	var stage atomic.Int32
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		data := "abcdef"
		w.Header().Set("ETag", `"v1"`)
		switch stage.Load() {
		case 1:
			http.Error(w, "expired", 403)
			return
		case 2:
			data = "UVWXYZ"
			w.Header().Set("ETag", `"v2"`)
		case 3:
			data = "UVWXYZ"
			w.Header().Set("ETag", `"v2"`)
			if r.Header.Get("If-Range") != "" {
				w.WriteHeader(416)
				return
			}
		case 4:
			w.Header().Set("Cache-Control", "no-store")
		case 5:
			w.Header().Set("ETag", `W/"v3"`)
		}
		w.Header().Set("Content-Type", "video/mp4")
		http.ServeContent(w, r, "v.mp4", time.Time{}, bytes.NewReader([]byte(data)))
	}))
	defer origin.Close()
	h := newLowMemEnv(t, origin.URL)
	defer h.CloseAllIdleConnections()
	for i, want := range []string{"abc", "expired\n", "UVW", "UVW", "abc", "abc"} {
		stage.Store(int32(i))
		w, f := hotGet(h, "bytes=0-2", "one")
		if w.Body.String() != want || (i == 1 && w.Code != 403) || (i >= 2 && i <= 3 && f["hotCache"] != "fallback") {
			t.Fatalf("stage %d: %q %v", i, w.Body.String(), f)
		}
		// An upstream private/no-store answer with a strong validator is now
		// cached internally (the client still receives no-store).
		if i == 4 && f["hotCache"] == "bypass" {
			t.Fatalf("stage 4: private/no-store response was not cached: %v", f)
		}
		// A weak ETag is not an If-Range validator and stays a bypass.
		if i == 5 && f["hotCache"] != "bypass" {
			t.Fatalf("stage 5: weak ETag should bypass, got %v", f)
		}
		if i == 5 && f["hotCacheReason"] != "weak-or-invalid-etag" {
			t.Fatalf("stage 5: weak ETag reason = %v, want weak-or-invalid-etag", f["hotCacheReason"])
		}
		if n, _ := StreamBudget(); n != 0 {
			t.Fatalf("reserved=%d", n)
		}
	}
}

// Real Emby stream answers commonly carry Cache-Control: private, no-store.
// The hot cache is process-local and keyed by authentication identity, so it
// must still cache those bytes internally for readahead while the client
// response stays no-store.
func TestHotCacheAllowsPrivateNoStoreUpstreamMedia(t *testing.T) {
	t.Setenv("PROXY_HOT_CACHE_MB", "1")
	data := make([]byte, 512<<10)
	for i := range data {
		data[i] = byte((i*13 + 7) % 251)
	}
	var calls, transferred atomic.Int64
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.Header().Set("ETag", `"private-media-v1"`)
		w.Header().Set("Cache-Control", "private, no-store")
		w.Header().Set("Content-Type", "video/mp4")
		http.ServeContent(&hotCounter{w, &transferred}, r, "v.mp4", time.Time{}, bytes.NewReader(data))
	}))
	defer origin.Close()
	h := newLowMemEnv(t, origin.URL)
	defer h.CloseAllIdleConnections()

	first, fields := hotGet(h, "bytes=0-131071", "one")
	if first.Code != 206 || len(first.Body.Bytes()) != 131072 || fields["hotCache"] != "miss" {
		t.Fatalf("first range = %d len=%d fields=%v", first.Code, len(first.Body.Bytes()), fields)
	}
	if fields["hotCacheValidator"] != "etag" {
		t.Fatalf("first hotCacheValidator = %v, want etag", fields["hotCacheValidator"])
	}
	transferred.Store(0)
	second, fields := hotGet(h, "bytes=0-131071", "one")
	if second.Code != 206 || !bytes.Equal(second.Body.Bytes(), data[:131072]) || fields["hotCache"] != "hit" {
		t.Fatalf("cached range = %d len=%d fields=%v", second.Code, len(second.Body.Bytes()), fields)
	}
	if got := transferred.Swap(0); got != 1 {
		t.Fatalf("second read pulled %d bytes from upstream; want only the 1-byte validation tail", got)
	}
	if calls.Load() != 2 {
		t.Fatalf("upstream calls = %d, want 2 (one validation byte per hit)", calls.Load())
	}
	if cc := second.Header().Get("Cache-Control"); cc != "no-store, no-transform" {
		t.Fatalf("client Cache-Control = %q, want no-store, no-transform", cc)
	}
}

// Some Emby media answers omit ETag entirely. Last-Modified or the total
// length must still allow the head-readahead cache to work.
func TestHotCacheWorksWithoutETag(t *testing.T) {
	for _, tc := range []struct {
		name     string
		modified time.Time
	}{
		{name: "last-modified", modified: time.Unix(1700000000, 0).UTC()},
		{name: "size-only", modified: time.Time{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("PROXY_HOT_CACHE_MB", "1")
			data := make([]byte, 256<<10)
			for i := range data {
				data[i] = byte((i*29 + 3) % 251)
			}
			var calls atomic.Int64
			origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				// Deliberately no ETag; ServeContent only emits Last-Modified
				// when modified is non-zero.
				w.Header().Set("Cache-Control", "private, no-store")
				w.Header().Set("Content-Type", "video/mp4")
				http.ServeContent(w, r, "v.mp4", tc.modified, bytes.NewReader(data))
			}))
			defer origin.Close()
			h := newLowMemEnv(t, origin.URL)
			defer h.CloseAllIdleConnections()

			first, fields := hotGet(h, "bytes=0-131071", "one")
			if first.Code != 206 || len(first.Body.Bytes()) != 131072 || fields["hotCache"] != "miss" {
				t.Fatalf("first range = %d len=%d fields=%v", first.Code, len(first.Body.Bytes()), fields)
			}
			wantValidator := "size"
			if !tc.modified.IsZero() {
				wantValidator = "last-modified"
			}
			if fields["hotCacheValidator"] != wantValidator {
				t.Fatalf("hotCacheValidator = %v, want %s", fields["hotCacheValidator"], wantValidator)
			}
			second, fields := hotGet(h, "bytes=0-131071", "one")
			if second.Code != 206 || !bytes.Equal(second.Body.Bytes(), data[:131072]) || fields["hotCache"] != "hit" {
				t.Fatalf("cached range = %d len=%d fields=%v", second.Code, len(second.Body.Bytes()), fields)
			}
			if calls.Load() != 2 {
				t.Fatalf("upstream calls = %d, want 2", calls.Load())
			}
		})
	}
}

func TestHotCacheResumeOffset(t *testing.T) {
	t.Setenv("PROXY_HOT_CACHE_MB", "1")
	var calls atomic.Int32
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "video/mp4")
		w.Header().Set("ETag", `"v1"`)
		if calls.Add(1) == 2 {
			if r.Header.Get("Range") != "bytes=4-9" {
				t.Errorf("shifted: %v", r.Header)
			}
			w.Header().Set("Content-Length", "6")
			w.Header().Set("Content-Range", "bytes 4-9/10")
			w.WriteHeader(206)
			_, _ = io.WriteString(w, "45")
			return
		}
		if calls.Load() == 3 && r.Header.Get("Range") != "bytes=6-9" {
			t.Errorf("resume: %v", r.Header)
		}
		http.ServeContent(w, r, "v.mp4", time.Time{}, bytes.NewReader([]byte("0123456789")))
	}))
	defer origin.Close()
	h := newLowMemEnv(t, origin.URL)
	defer h.CloseAllIdleConnections()
	hotGet(h, "bytes=1-3", "one")
	// A bounded read still exercises recovery after a cached prefix.
	w, f := hotGet(h, "bytes=1-9", "one")
	if w.Body.String() != "123456789" || calls.Load() != 3 || f["hotCache"] != "hit" {
		t.Fatalf("body=%q calls=%d fields=%v", w.Body.String(), calls.Load(), f)
	}
}

func TestHotCacheBounds(t *testing.T) {
	t.Setenv("PROXY_HOT_CACHE_MB", "0")
	if newHotCache() != nil {
		t.Fatal("disabled cache")
	}
	t.Setenv("PROXY_HOT_CACHE_MB", "1")
	c := newHotCache()
	v := hotVersion{size: 2 << 20}
	key := hotKey{1}
	c.put(key, v, 0, []byte("abc"))
	c.put(key, v, 10, []byte("xyz"))
	if hit := c.prefix(key, "bytes=0-20"); hit != nil {
		t.Fatal("gap exposed")
	}
	c.put(key, v, 0, make([]byte, 2<<20))
	if c.lru.Len() != 16 || c.prefix(key, "bytes=0-100") != nil {
		t.Fatal("eviction failed")
	}
	var wg sync.WaitGroup
	for i := range 8 {
		wg.Go(func() {
			data := bytes.Repeat([]byte{byte(i)}, 4000)
			for range 100 {
				c.put(key, hotVersion{size: 5000, etag: fmt.Sprint(i)}, 0, data)
				if hit := c.prefix(key, "bytes=0-4000"); hit != nil {
					releaseStreamBytes(int64(len(hit.data)))
					if !bytes.Equal(hit.data, bytes.Repeat([]byte{hit.version.etag[0] - '0'}, 4000)) {
						t.Error("mixed versions")
						return
					}
				}
			}
		})
	}
	wg.Wait()
	c.cleanup(time.Now().Add(hotTTL))
	if len(c.assets) != 0 || c.lru.Len() != 0 {
		t.Fatal("expired pages retained")
	}
}

func TestHotCacheAudioSample(t *testing.T) {
	file := os.Getenv("PROXY_TEST_AUDIO_FILE")
	if file == "" {
		t.Skip("optional local MP4 fixture")
	}
	data, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("PROXY_HOT_CACHE_MB", "8")
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("ETag", `"sample"`)
		http.ServeContent(w, r, "sample.mp4", time.Time{}, bytes.NewReader(data))
	}))
	defer origin.Close()
	h := newLowMemEnv(t, origin.URL)
	defer h.CloseAllIdleConnections()
	for _, state := range []string{"miss", "hit"} {
		w, f := hotGet(h, "bytes=0-", "sample")
		if !bytes.Equal(data, w.Body.Bytes()) || f["hotCache"] != state {
			t.Fatalf("%s %v", state, f)
		}
	}
}
