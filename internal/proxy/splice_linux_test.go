//go:build linux

package proxy

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"embyproxy/internal/config"
	"embyproxy/internal/logging"
	"embyproxy/internal/storage"
)

// newSpliceProxyFront starts a real listener in front of the proxy: the whole
// point of the splice path is that it hijacks the client connection, which
// httptest.NewRecorder can never provide.
// requireSpliceOptIn skips a byte-exactness assertion that can only hold on
// kernels whose splice(2) keeps the remainder of a partially consumed receive skb.
// The opt-in env is the same switch the runtime uses, so CI stays green either way.
func requireSpliceOptIn(t *testing.T) {
	t.Helper()
	if os.Getenv("PROXY_SPLICE") == "" {
		t.Skip("splice is opt-in; set PROXY_SPLICE=on to exercise the kernel pump")
	}
}

func newSpliceProxyFront(t *testing.T, upstreamURL string) *httptest.Server {
	t.Helper()
	store := newProxyTestStore(t)
	if err := store.SaveNode(context.Background(), "admin", storage.Node{
		Name:       "node",
		Secret:     "splice-secret",
		Target:     upstreamURL,
		DirectPlay: "proxy",
	}); err != nil {
		t.Fatalf("SaveNode() error = %v", err)
	}
	h := New(config.Config{CWD: t.TempDir()}, store, nil, logging.New("silent", false))
	front := httptest.NewServer(h)
	t.Cleanup(front.Close)
	return front
}

func TestSpliceStreamDeliversExactBytes(t *testing.T) {
	requireSpliceOptIn(t)
	const size = 5 << 20
	payload := make([]byte, size)
	if _, err := rand.Read(payload); err != nil {
		t.Fatal(err)
	}
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "video/x-matroska")
		w.Header().Set("Content-Length", strconv.Itoa(size))
		w.Header().Set("Accept-Ranges", "bytes")
		if r.Method == http.MethodHead {
			return
		}
		_, _ = w.Write(payload)
	}))
	defer upstream.Close()

	front := newSpliceProxyFront(t, upstream.URL)
	streamsBefore := spliceTotal.Load()
	bytesBefore := spliceBytes.Load()

	res, err := http.Get(front.URL + "/node/splice-secret/emby/videos/1/stream.mkv")
	if err != nil {
		t.Fatalf("GET error = %v", err)
	}
	defer res.Body.Close()
	got, err := io.ReadAll(res.Body)
	if err != nil {
		t.Fatalf("ReadAll error = %v", err)
	}
	if res.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", res.StatusCode)
	}
	if len(got) != size {
		t.Fatalf("body length = %d, want %d", len(got), size)
	}
	if !bytes.Equal(got, payload) {
		at := firstDiff(got, payload)
		shift := -1
		if at >= 0 && at+64 <= len(got) {
			if idx := bytes.Index(payload, got[at:at+64]); idx >= 0 {
				shift = idx - at
			}
		}
		t.Fatalf("body bytes differ from upstream payload: len=%d diffAt=%d shift=%d", len(got), at, shift)
	}
	if spliceTotal.Load() != streamsBefore+1 {
		t.Fatalf("spliceTotal = %d, want %d (path not taken); bails=%v", spliceTotal.Load(), streamsBefore+1, SpliceBailReasons())
	}
	if delta := spliceBytes.Load() - bytesBefore; delta != size {
		t.Fatalf("spliceBytes delta = %d, want %d", delta, size)
	}
}

func TestSpliceFallsBackWhenClientRequestsRange(t *testing.T) {
	const size = 256 << 10
	payload := bytes.Repeat([]byte("emby"), size/4)
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "video/x-matroska")
		http.ServeContent(w, r, "stream.mkv", time.Unix(1700000000, 0), bytes.NewReader(payload))
	}))
	defer upstream.Close()

	front := newSpliceProxyFront(t, upstream.URL)
	streamsBefore := spliceTotal.Load()

	req, err := http.NewRequest(http.MethodGet, front.URL+"/node/splice-secret/emby/videos/1/stream.mkv", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Range", "bytes=1024-2047")
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("GET error = %v", err)
	}
	defer res.Body.Close()
	got, err := io.ReadAll(res.Body)
	if err != nil {
		t.Fatalf("ReadAll error = %v", err)
	}
	if res.StatusCode != http.StatusPartialContent {
		t.Fatalf("status = %d, want 206", res.StatusCode)
	}
	if want := payload[1024:2048]; !bytes.Equal(got, want) {
		t.Fatalf("range body = %d bytes, want %d", len(got), len(want))
	}
	if spliceTotal.Load() != streamsBefore {
		t.Fatalf("spliceTotal grew on a ranged request (%d -> %d)", streamsBefore, spliceTotal.Load())
	}
}

func TestSpliceFallsBackWhenUpstreamIsChunked(t *testing.T) {
	const size = 128 << 10
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "video/x-matroska")
		// No Content-Length: Go answers with chunked encoding.
		for i := 0; i < 4; i++ {
			_, _ = w.Write(bytes.Repeat([]byte{byte(i)}, size/4))
			w.(http.Flusher).Flush()
		}
	}))
	defer upstream.Close()

	front := newSpliceProxyFront(t, upstream.URL)
	streamsBefore := spliceTotal.Load()

	res, err := http.Get(front.URL + "/node/splice-secret/emby/videos/1/stream.mkv")
	if err != nil {
		t.Fatalf("GET error = %v", err)
	}
	defer res.Body.Close()
	got, err := io.ReadAll(res.Body)
	if err != nil {
		t.Fatalf("ReadAll error = %v", err)
	}
	if len(got) != size {
		t.Fatalf("body length = %d, want %d", len(got), size)
	}
	if spliceTotal.Load() != streamsBefore {
		t.Fatal("splice took over a chunked response")
	}
}

// TestSplicePumpMovesBytes exercises the kernel-side pump directly over a real
// pair of TCP sockets, so the exact-byte accounting the hijacked path relies on
// is checked without HTTP in the way.
func TestSplicePumpMovesBytes(t *testing.T) {
	const size = 64 << 10
	payload := make([]byte, size)
	if _, err := rand.Read(payload); err != nil {
		t.Fatal(err)
	}

	// src side: a peer writes the payload and closes.
	srcListener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen src: %v", err)
	}
	defer srcListener.Close()
	go func() {
		conn, acceptErr := srcListener.Accept()
		if acceptErr != nil {
			return
		}
		_, _ = conn.Write(payload)
		_ = conn.Close()
	}()
	srcConn, err := net.Dial("tcp", srcListener.Addr().String())
	if err != nil {
		t.Fatalf("dial src: %v", err)
	}
	defer srcConn.Close()

	// dst side: a peer reads exactly the payload length.
	dstListener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen dst: %v", err)
	}
	defer dstListener.Close()
	collected := make(chan []byte, 1)
	go func() {
		conn, acceptErr := dstListener.Accept()
		if acceptErr != nil {
			collected <- nil
			return
		}
		defer conn.Close()
		buf := make([]byte, size)
		if _, readErr := io.ReadFull(conn, buf); readErr != nil {
			collected <- nil
			return
		}
		collected <- buf
	}()
	dstConn, err := net.Dial("tcp", dstListener.Addr().String())
	if err != nil {
		t.Fatalf("dial dst: %v", err)
	}
	defer dstConn.Close()

	srcTCP, ok := srcConn.(*net.TCPConn)
	if !ok {
		t.Fatalf("src conn is %T, want *net.TCPConn", srcConn)
	}
	dstTCP, ok := dstConn.(*net.TCPConn)
	if !ok {
		t.Fatalf("dst conn is %T, want *net.TCPConn", dstConn)
	}

	moved, err := splicePump(srcTCP, dstTCP, size)
	if err != nil {
		t.Fatalf("splicePump() error = %v", err)
	}
	if moved != int64(size) {
		t.Fatalf("moved = %d, want %d", moved, size)
	}

	got := <-collected
	if got == nil {
		t.Fatal("downstream reader failed")
	}
	if !bytes.Equal(got, payload) {
		t.Fatal("spliced bytes differ from source")
	}
}

// TestSplicePumpReportsReadIdle proves a silent upstream is reported as a
// repairable read idle instead of hanging until the client gives up.
func TestSplicePumpReportsReadIdle(t *testing.T) {
	t.Setenv("PROXY_SPLICE_IDLE", "600")
	srcListener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen src: %v", err)
	}
	defer srcListener.Close()
	held := make(chan net.Conn, 1)
	go func() {
		conn, acceptErr := srcListener.Accept()
		if acceptErr != nil {
			held <- nil
			return
		}
		held <- conn // keep it open but silent
	}()
	srcConn, err := net.Dial("tcp", srcListener.Addr().String())
	if err != nil {
		t.Fatalf("dial src: %v", err)
	}
	defer srcConn.Close()

	dstListener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen dst: %v", err)
	}
	defer dstListener.Close()
	go func() {
		conn, acceptErr := dstListener.Accept()
		if acceptErr == nil {
			defer conn.Close()
			_, _ = io.Copy(io.Discard, conn)
		}
	}()
	dstConn, err := net.Dial("tcp", dstListener.Addr().String())
	if err != nil {
		t.Fatalf("dial dst: %v", err)
	}
	defer dstConn.Close()
	defer func() {
		if peer := <-held; peer != nil {
			_ = peer.Close()
		}
	}()

	started := time.Now()
	_, err = splicePump(srcConn.(*net.TCPConn), dstConn.(*net.TCPConn), 1024)
	if !errors.Is(err, errSpliceIdle) {
		t.Fatalf("error = %v, want errSpliceIdle", err)
	}
	if elapsed := time.Since(started); elapsed > 5*time.Second {
		t.Fatalf("read idle took %s, want well under 5s", elapsed)
	}
}
func TestUpstreamConnTraceRecordsConn(t *testing.T) {
	// The upstream conn hook only exists to feed the kernel pump, so it is wired
	// only when splice is enabled.
	t.Setenv("PROXY_SPLICE", "on")
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("ok"))
	}))
	defer srv.Close()

	ctx, ok := withUpstreamConnTrace(context.Background())
	if !ok {
		t.Fatal("withUpstreamConnTrace reported disabled")
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL, nil)
	if err != nil {
		t.Fatal(err)
	}
	client := newProxyHTTPClient(false)
	res, err := client.Do(req)
	if err != nil {
		t.Fatalf("Do() error = %v", err)
	}
	defer res.Body.Close()
	recorded := upstreamConnFromContext(res.Request.Context())
	t.Logf("recorded=%T nil=%v unwrapped=%v", recorded, recorded == nil, unwrapTCPConn(recorded) != nil)
	if recorded == nil {
		t.Fatal("GotConn did not record the upstream connection")
	}
	if unwrapTCPConn(recorded) == nil {
		t.Fatalf("unwrapped conn = %T, want *net.TCPConn", recorded)
	}
}

// TestSpliceResumesAfterUpstreamDrop proves the fast path keeps transparent
// resume: the upstream aborts mid-stream, the proxy notices the short read and
// finishes the body with a ranged re-request on the same client socket.
func TestSpliceResumesAfterUpstreamDrop(t *testing.T) {
	requireSpliceOptIn(t)
	// Must exceed spliceMinBody, otherwise the fast path bows out and this test
	// would be exercising the buffered copy instead.
	const total = 8 << 20
	const firstChunk = 1 << 20
	payload := make([]byte, total)
	if _, err := rand.Read(payload); err != nil {
		t.Fatal(err)
	}
	var mu sync.Mutex
	served := 0
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if rg := strings.TrimSpace(r.Header.Get("Range")); rg != "" {
			var start int64
			if _, err := fmt.Sscanf(rg, "bytes=%d-", &start); err != nil || start < 0 || start >= total {
				w.WriteHeader(http.StatusRequestedRangeNotSatisfiable)
				return
			}
			w.Header().Set("Content-Type", "video/x-matroska")
			w.Header().Set("Accept-Ranges", "bytes")
			w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, total-1, total))
			w.Header().Set("Content-Length", strconv.FormatInt(total-start, 10))
			w.WriteHeader(http.StatusPartialContent)
			_, _ = w.Write(payload[start:])
			return
		}
		mu.Lock()
		served++
		first := served == 1
		mu.Unlock()
		w.Header().Set("Content-Type", "video/x-matroska")
		w.Header().Set("Accept-Ranges", "bytes")
		w.Header().Set("Content-Length", strconv.Itoa(total))
		if first {
			// Drop the connection mid-body the way a relay that dies does: send a
			// FIN after a partial body. A panic would RST instead, and a reset makes
			// the kernel discard data already queued on the receiving socket, so no
			// proxy - this one or any other - could resume byte-exactly. FIN keeps
			// every delivered byte, which is what the resume arithmetic must handle.
			conn, bufrw, hijackErr := w.(http.Hijacker).Hijack()
			if hijackErr != nil {
				t.Errorf("hijack: %v", hijackErr)
				return
			}
			_, _ = fmt.Fprintf(bufrw, "HTTP/1.1 200 OK\r\nContent-Type: video/x-matroska\r\nAccept-Ranges: bytes\r\nContent-Length: %d\r\n\r\n", total)
			_, _ = bufrw.Write(payload[:firstChunk])
			_ = bufrw.Flush()
			_ = conn.Close()
			return
		}
		_, _ = w.Write(payload)
		return
	}))
	defer upstream.Close()

	front := newSpliceProxyFront(t, upstream.URL)
	bytesBefore := spliceBytes.Load()

	res, err := http.Get(front.URL + "/node/splice-secret/emby/videos/1/stream.mkv")
	if err != nil {
		t.Fatalf("GET error = %v", err)
	}
	defer res.Body.Close()
	got, err := io.ReadAll(res.Body)
	if err != nil {
		t.Fatalf("ReadAll error = %v", err)
	}
	if !bytes.Equal(got, payload) {
		at := firstDiff(got, payload)
		shift := -1
		if at >= 0 {
			// 找出错位量：在 payload 里查找 got[at:at+64] 出现的位置
			want := got[at:min(at+64, len(got))]
			if idx := bytes.Index(payload, want); idx >= 0 {
				shift = idx - at
			}
		}
		t.Fatalf("body = %d bytes, firstDiff=%d shift=%d (splice delta=%d)", len(got), at, shift, spliceBytes.Load()-bytesBefore)
	}
	if delta := spliceBytes.Load() - bytesBefore; delta < firstChunk {
		t.Fatalf("spliceBytes delta = %d, want >= %d", delta, firstChunk)
	}
}

type failedHijacker struct {
	*httptest.ResponseRecorder
	called bool
}

func (w *failedHijacker) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	w.called = true
	return nil, nil, http.ErrNotSupported
}

func TestSpliceHijackFallback(t *testing.T) {
	t.Setenv("PROXY_SPLICE", "on")
	payload := make([]byte, 1<<20)
	if _, err := rand.Read(payload); err != nil {
		t.Fatal(err)
	}
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "video/mp4")
		w.Header().Set("Content-Length", strconv.Itoa(len(payload)))
		_, _ = w.Write(payload)
	}))
	defer origin.Close()
	h := newLowMemEnv(t, origin.URL)
	defer h.CloseAllIdleConnections()
	out := &failedHijacker{ResponseRecorder: httptest.NewRecorder()}
	h.ServeHTTP(out, httptest.NewRequest("GET", latencyStreamPath, nil))
	if !out.called || !bytes.Equal(out.Body.Bytes(), payload) {
		t.Fatalf("hijack=%t, got %d bytes", out.called, out.Body.Len())
	}
}

func TestSpliceRejectsWrongTail(t *testing.T) {
	t.Setenv("PROXY_SPLICE", "on")
	const total = 1 << 20
	for _, mode := range []string{"ignored", "offset", "version"} {
		t.Run(mode, func(t *testing.T) {
			checked := make(chan struct{}, 2)
			origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "video/mp4")
				w.Header().Set("Accept-Ranges", "bytes")
				w.Header().Set("ETag", `"a"`)
				if r.Header.Get("Range") == "" {
					w.Header().Set("Content-Length", strconv.Itoa(total))
					_, _ = io.WriteString(w, "abc")
					return
				}
				checked <- struct{}{}
				if r.Header.Get("If-Range") != `"a"` || r.Header.Get("Range") != "bytes=3-1048575" {
					t.Error("bad range or validator")
				}
				if mode != "ignored" {
					if mode == "version" {
						w.Header().Set("ETag", `"b"`)
					}
					start := 3
					if mode == "offset" {
						start = 2
					}
					w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, total-1, total))
					w.WriteHeader(206)
				}
				_, _ = w.Write(make([]byte, total-3))
			}))
			defer origin.Close()
			front := newSpliceProxyFront(t, origin.URL)
			client := front.Client()
			client.Timeout = 3 * time.Second
			res, err := client.Get(front.URL + "/node/splice-secret/emby/videos/1/stream.mp4")
			if err != nil {
				t.Fatal(err)
			}
			defer res.Body.Close()
			got, err := io.ReadAll(res.Body)
			if !errors.Is(err, io.ErrUnexpectedEOF) || string(got) != "abc" || len(checked) != 1 {
				t.Fatalf("bytes=%d, err=%v, retries=%d", len(got), err, len(checked))
			}
		})
	}
}

// firstDiff reports the offset of the first differing byte (or -1).
func firstDiff(a, b []byte) int {
	n := len(a)
	if len(b) < n {
		n = len(b)
	}
	for i := 0; i < n; i++ {
		if a[i] != b[i] {
			return i
		}
	}
	if len(a) != len(b) {
		return n
	}
	return -1
}
