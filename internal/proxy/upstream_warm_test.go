package proxy

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"embyproxy/internal/config"
	"embyproxy/internal/logging"
	"embyproxy/internal/storage"
)

func TestUpstreamWarmInterval(t *testing.T) {
	tests := []struct {
		raw  string
		want time.Duration
	}{
		{raw: "", want: 20 * time.Second},
		{raw: "0", want: 0},
		{raw: "45", want: 45 * time.Second},
		{raw: "1", want: 5 * time.Second},
		{raw: "-3", want: 20 * time.Second},
		{raw: "abc", want: 20 * time.Second},
		{raw: "9999999", want: 24 * time.Hour},
	}
	for _, tt := range tests {
		t.Run("value_"+tt.raw, func(t *testing.T) {
			t.Setenv("PROXY_UPSTREAM_WARM_INTERVAL_SEC", tt.raw)
			if got := upstreamWarmInterval(); got != tt.want {
				t.Fatalf("upstreamWarmInterval() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestUpstreamWarmIntervalFollowsShorterIdleDeadline(t *testing.T) {
	old := proxyConnIdleTimeout
	t.Cleanup(func() { proxyConnIdleTimeout = old })
	t.Setenv("PROXY_UPSTREAM_WARM_INTERVAL_SEC", "")

	proxyConnIdleTimeout = 9 * time.Second
	if got, want := upstreamWarmInterval(), 6*time.Second; got != want {
		t.Fatalf("upstreamWarmInterval() with 9s idle deadline = %v, want %v", got, want)
	}
	// A long idle deadline must not make the derived default chattier than the
	// 30s cap.
	proxyConnIdleTimeout = 120 * time.Second
	if got, want := upstreamWarmInterval(), 30*time.Second; got != want {
		t.Fatalf("upstreamWarmInterval() with 120s idle deadline = %v, want %v", got, want)
	}
}

// Regression: the probe interval used to equal the idle read deadline. On an
// HTTP/2 upstream the transport's read loop then hit i/o timeout just before
// every tick; the probe reused the dying connection, failed, and never warmed
// a replacement. After the connection expires a sweep must retry on a fresh
// connection and leave three warm connections (one per proxy pool) behind.
func TestUpstreamWarmerRecoversAfterIdleConnectionsExpire(t *testing.T) {
	oldIdle := proxyConnIdleTimeout
	proxyConnIdleTimeout = 120 * time.Millisecond
	t.Cleanup(func() { proxyConnIdleTimeout = oldIdle })

	var requests atomic.Int32
	var newConns atomic.Int32
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		_, _ = w.Write([]byte("Emby Server"))
	}))
	srv.EnableHTTP2 = true
	srv.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		if state == http.StateNew {
			newConns.Add(1)
		}
	}
	srv.StartTLS()
	defer srv.Close()

	store, err := storage.New(filepath.Join(t.TempDir(), "proxy.db"))
	if err != nil {
		t.Fatalf("storage.New() error = %v", err)
	}
	defer store.Close()
	if err := store.SaveNode(context.Background(), "admin", storage.Node{Name: "uhdnow", Target: srv.URL}); err != nil {
		t.Fatalf("SaveNode() error = %v", err)
	}
	h := New(config.Config{}, store, nil, logging.New("silent", false))
	for _, client := range []*http.Client{h.noRedirectClient, h.playbackActionClient, h.playbackStreamClient} {
		tr, ok := client.Transport.(*http.Transport)
		if !ok {
			t.Fatal("proxy transport is not *http.Transport")
		}
		tr.TLSClientConfig.InsecureSkipVerify = true // httptest certificate is self-signed
	}

	h.warmUpstreamConnections(context.Background())
	if got := requests.Load(); got != 3 {
		t.Fatalf("first sweep requests = %d, want 3", got)
	}
	if got := newConns.Load(); got != 3 {
		t.Fatalf("first sweep new connections = %d, want 3", got)
	}

	// Let the per-read idle deadline expire on the idle HTTP/2 connections.
	time.Sleep(4 * proxyConnIdleTimeout)

	h.warmUpstreamConnections(context.Background())
	if got := requests.Load(); got != 6 {
		t.Fatalf("sweep after idle expiry requests = %d, want 6 (stale connections must be retried on fresh ones)", got)
	}
	if got := newConns.Load(); got != 6 {
		t.Fatalf("connections after idle expiry = %d, want 6 (three expired + three fresh warm connections)", got)
	}
}

// The warmer must probe the same three pools real traffic uses, hit the
// node's active target (including a target base path), and leave the
// connections in the idle pool so a second sweep reuses them instead of
// opening new TCP connections.
func TestUpstreamWarmerProbesAllProxyPoolsAndReusesConnections(t *testing.T) {
	var requests atomic.Int32
	var newConns atomic.Int32
	var pathsMu sync.Mutex
	var paths []string
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		pathsMu.Lock()
		paths = append(paths, r.URL.Path)
		pathsMu.Unlock()
		w.Header().Set("Content-Type", "text/plain")
		_, _ = w.Write([]byte("Emby Server"))
	}))
	srv.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		if state == http.StateNew {
			newConns.Add(1)
		}
	}
	srv.Start()
	defer srv.Close()

	store, err := storage.New(filepath.Join(t.TempDir(), "proxy.db"))
	if err != nil {
		t.Fatalf("storage.New() error = %v", err)
	}
	defer store.Close()
	target := srv.URL + "/emby"
	if err := store.SaveNode(context.Background(), "admin", storage.Node{Name: "guanlan", Target: target}); err != nil {
		t.Fatalf("SaveNode() error = %v", err)
	}
	h := New(config.Config{}, store, nil, logging.New("silent", false))

	h.warmUpstreamConnections(context.Background())
	if got := requests.Load(); got != 3 {
		t.Fatalf("first sweep requests = %d, want 3 (standard, playbackAction, playbackStream)", got)
	}
	if got := newConns.Load(); got != 3 {
		t.Fatalf("first sweep new connections = %d, want 3", got)
	}
	pathsMu.Lock()
	for _, path := range paths {
		if path != "/emby/System/Ping" {
			t.Errorf("probe path = %q, want %q", path, "/emby/System/Ping")
		}
	}
	pathsMu.Unlock()

	h.warmUpstreamConnections(context.Background())
	if got := requests.Load(); got != 6 {
		t.Fatalf("second sweep requests = %d, want 6", got)
	}
	if got := newConns.Load(); got != 3 {
		t.Fatalf("second sweep new connections = %d, want 3 (all probes should reuse warm connections)", got)
	}

	// A warm probe is not a routing health check: it must not ban the line.
	if _, banned := h.lineBan.Get("admin:guanlan|" + target); banned {
		t.Fatal("warmer must not ban the upstream target")
	}
	if got := h.getActiveTarget("admin:guanlan", []string{target}); got != target {
		t.Fatalf("active target = %q, want %q", got, target)
	}
}

// A redirecting ping must not silently warm some other host.
func TestUpstreamWarmerDoesNotFollowRedirects(t *testing.T) {
	var otherRequests atomic.Int32
	other := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		otherRequests.Add(1)
		_, _ = w.Write([]byte("ok"))
	}))
	defer other.Close()
	var requests atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		http.Redirect(w, r, other.URL+"/login", http.StatusFound)
	}))
	defer upstream.Close()

	store, err := storage.New(filepath.Join(t.TempDir(), "proxy.db"))
	if err != nil {
		t.Fatalf("storage.New() error = %v", err)
	}
	defer store.Close()
	if err := store.SaveNode(context.Background(), "admin", storage.Node{Name: "guanlan", Target: upstream.URL}); err != nil {
		t.Fatalf("SaveNode() error = %v", err)
	}
	h := New(config.Config{}, store, nil, logging.New("silent", false))
	h.warmUpstreamConnections(context.Background())

	if got := requests.Load(); got != 3 {
		t.Fatalf("upstream requests = %d, want 3", got)
	}
	if got := otherRequests.Load(); got != 0 {
		t.Fatalf("redirect target requests = %d, want 0", got)
	}
}

// The latency that motivated the warmer is a TLS handshake. Over HTTPS the
// second sweep must still reuse the connections established by the first.
func TestUpstreamWarmerReusesTLSConnections(t *testing.T) {
	var requests atomic.Int32
	var newConns atomic.Int32
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		_, _ = w.Write([]byte("Emby Server"))
	}))
	srv.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		if state == http.StateNew {
			newConns.Add(1)
		}
	}
	srv.StartTLS()
	defer srv.Close()

	store, err := storage.New(filepath.Join(t.TempDir(), "proxy.db"))
	if err != nil {
		t.Fatalf("storage.New() error = %v", err)
	}
	defer store.Close()
	if err := store.SaveNode(context.Background(), "admin", storage.Node{Name: "guanlan", Target: srv.URL}); err != nil {
		t.Fatalf("SaveNode() error = %v", err)
	}
	h := New(config.Config{}, store, nil, logging.New("silent", false))
	for _, client := range []*http.Client{h.noRedirectClient, h.playbackActionClient, h.playbackStreamClient} {
		tr, ok := client.Transport.(*http.Transport)
		if !ok || tr.TLSClientConfig == nil {
			t.Fatal("proxy transport is missing its TLS config")
		}
		// httptest's certificate is self-signed; only the test trusts it.
		tr.TLSClientConfig.InsecureSkipVerify = true
	}

	h.warmUpstreamConnections(context.Background())
	if got := requests.Load(); got != 3 {
		t.Fatalf("first TLS sweep requests = %d, want 3", got)
	}
	if got := newConns.Load(); got != 3 {
		t.Fatalf("first TLS sweep new connections = %d, want 3", got)
	}
	h.warmUpstreamConnections(context.Background())
	if got := requests.Load(); got != 6 {
		t.Fatalf("second TLS sweep requests = %d, want 6", got)
	}
	if got := newConns.Load(); got != 3 {
		t.Fatalf("second TLS sweep new connections = %d, want 3 (handshakes must not repeat)", got)
	}
}

// After failover picks another line, the next sweep should warm that line.
func TestUpstreamWarmerFollowsActiveTarget(t *testing.T) {
	var first atomic.Int32
	var second atomic.Int32
	srvFirst := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		first.Add(1)
		_, _ = w.Write([]byte("Emby Server"))
	}))
	defer srvFirst.Close()
	srvSecond := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		second.Add(1)
		_, _ = w.Write([]byte("Emby Server"))
	}))
	defer srvSecond.Close()

	store, err := storage.New(filepath.Join(t.TempDir(), "proxy.db"))
	if err != nil {
		t.Fatalf("storage.New() error = %v", err)
	}
	defer store.Close()
	targets := []string{srvFirst.URL, srvSecond.URL}
	if err := store.SaveNode(context.Background(), "admin", storage.Node{Name: "guanlan", Target: strings.Join(targets, "\n")}); err != nil {
		t.Fatalf("SaveNode() error = %v", err)
	}
	h := New(config.Config{}, store, nil, logging.New("silent", false))
	h.warmUpstreamConnections(context.Background())
	if first.Load() != 3 || second.Load() != 0 {
		t.Fatalf("first sweep hits = (%d, %d), want (3, 0)", first.Load(), second.Load())
	}
	if !h.markTargetHealthy("admin:guanlan", targets, srvSecond.URL, srvFirst.URL) {
		t.Fatal("markTargetHealthy() did not switch the active target")
	}
	h.warmUpstreamConnections(context.Background())
	if first.Load() != 3 || second.Load() != 3 {
		t.Fatalf("after failover hits = (%d, %d), want (3, 3)", first.Load(), second.Load())
	}
}
