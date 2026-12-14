package proxy

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"embyproxy/internal/config"
	"embyproxy/internal/identity"
	"embyproxy/internal/logging"
	"embyproxy/internal/storage"
)

// stalledOrigin pushes a megabyte and then holds the connection open without
// sending anything else — the "upstream froze mid-stream" shape that used to pin
// a reader goroutine plus its 2–3 MiB of pooled buffers until the two-minute
// read deadline fired. `gone` closes when the origin sees the proxy drop the
// upstream request, which is the observable proof that the reader was unblocked.
func stalledOrigin(t *testing.T) (srv *httptest.Server, gone <-chan struct{}, release chan struct{}) {
	t.Helper()
	goneCh := make(chan struct{})
	var once sync.Once
	release = make(chan struct{})
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// No ETag/Accept-Ranges: forces the plain copy path instead of resume.
		w.Header().Set("Content-Type", "video/mp4")
		w.Header().Set("Content-Length", fmt.Sprintf("%d", 64<<20))
		w.WriteHeader(http.StatusOK)
		// 64 KiB fits in the socket buffers, so this write never blocks: the
		// handler is guaranteed to reach the stall below, which is the only place
		// the teardown can be observed.
		if _, err := w.Write(make([]byte, 64<<10)); err != nil {
			once.Do(func() { close(goneCh) })
			return
		}
		if f, ok := w.(http.Flusher); ok {
			f.Flush()
		}
		select {
		case <-release:
		case <-r.Context().Done():
		case <-time.After(30 * time.Second):
		}
		once.Do(func() { close(goneCh) })
	}))
	t.Cleanup(srv.Close)
	return srv, goneCh, release
}

func newLowMemEnv(t *testing.T, target string) *Handler {
	t.Helper()
	store, err := storage.New(filepath.Join(t.TempDir(), "proxy.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	node := storage.Node{Name: "lowmem", Target: target}
	if err := store.SaveNode(context.Background(), "admin", node); err != nil {
		t.Fatal(err)
	}
	cfg := config.Config{CWD: t.TempDir()}
	return New(cfg, store, identity.NewManager(store), logging.New("silent", false))
}

// TestClientAbortUnblocksUpstreamReader is the regression guard for the stall the
// audit flagged: when the player skips or seeks, the client closes the socket
// while the reader goroutine is still blocked inside res.Body.Read on a stalled
// upstream. The write side already notices the dead client; before the fix the
// read side had no way to be told, so one goroutine and its stream buffers
// survived for up to two minutes per skip.
func TestClientAbortUnblocksUpstreamReader(t *testing.T) {
	origin, gone, release := stalledOrigin(t)
	defer close(release)

	prevIdle := proxyConnIdleTimeout
	proxyConnIdleTimeout = 3 * time.Second
	defer func() { proxyConnIdleTimeout = prevIdle }()

	h := newLowMemEnv(t, origin.URL)
	defer h.CloseAllIdleConnections()

	server := httptest.NewServer(h)
	defer server.Close()

	base, _ := StreamBudget()
	if base != 0 {
		t.Fatalf("budget should start clean, reserved=%d", base)
	}

	front, err := net.Dial("tcp", server.Listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	_, _ = fmt.Fprintf(front, "GET /lowmem/emby/videos/1/stream.mp4 HTTP/1.1\r\nHost: %s\r\nUser-Agent: test\r\n\r\n", server.Listener.Addr().String())

	buf := make([]byte, 4096)
	if _, err := front.Read(buf); err != nil {
		t.Fatalf("initial read: %v", err)
	}

	// The stream must actually be in flight, otherwise the assertion below would
	// pass vacuously.
	reservedSeen := int64(0)
	for deadline := time.Now().Add(2 * time.Second); time.Now().Before(deadline); {
		if reserved, _ := StreamBudget(); reserved > 0 {
			reservedSeen = reserved
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if reservedSeen == 0 {
		t.Fatal("no stream geometry was reserved: the request never entered the stream copy path")
	}

	// RST, like a player that pauses and drops its sockets.
	if tc, ok := front.(*net.TCPConn); ok {
		_ = tc.SetLinger(0)
	}
	_ = front.Close()

	select {
	case <-gone:
	case <-time.After(8 * time.Second):
		t.Fatal("upstream reader still blocked 8s after the client aborted (idle deadline is 2m)")
	}

	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); {
		if reserved, _ := StreamBudget(); reserved == 0 {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	reserved, limit := StreamBudget()
	t.Fatalf("stream budget not released after client abort: reserved=%d limit=%d", reserved, limit)
}

// CloseAllIdleConnections is a test-only convenience: the upstream clients keep
// idle sockets around, which would outlive the httptest servers.
func (h *Handler) CloseAllIdleConnections() {
	for _, c := range []*http.Client{
		h.noRedirectClient,
		h.defaultFollowClient,
		h.playbackActionClient,
		h.playbackStreamClient,
		h.playbackStreamProbeClient,
		h.imageFollowClient,
		h.rawDirectClient,
	} {
		if c != nil {
			c.CloseIdleConnections()
		}
	}
}
