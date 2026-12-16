package proxy

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
)

const latencyStreamPath = "/lowmem/emby/videos/1/stream.mp4"

// The origin waits for the player to see the prefix before sending the tail.
// A recorder would hide buffering by the real HTTP server.
func TestPlaybackPrefixBeforeTail(t *testing.T) {
	t.Setenv("PROXY_SPLICE", "off")
	for _, tc := range []struct {
		name        string
		start, size int
		resume      bool
	}{
		{"start", 0, 4 << 20, false},
		{"seek", 8192, 4 << 20, true},
		{"small-range", 1024, 4096, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			data := bytes.Repeat([]byte("0123456789abcdef"), tc.size/16)
			const prefix = 512
			release := make(chan struct{})
			status := http.StatusOK
			var rg, cr string
			if tc.start > 0 {
				status = http.StatusPartialContent
				rg = fmt.Sprintf("bytes=%d-", tc.start)
				cr = fmt.Sprintf("bytes %d-%d/%d", tc.start, tc.start+tc.size-1, tc.start+tc.size)
			}
			origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if got := r.Header.Get("Range"); got != rg {
					t.Errorf("Range=%q want %q", got, rg)
				}
				w.Header().Set("Content-Type", "video/mp4")
				w.Header().Set("Content-Length", fmt.Sprint(tc.size))
				if cr != "" {
					w.Header().Set("Content-Range", cr)
				}
				if tc.resume {
					w.Header().Set("ETag", `"v1"`)
				}
				w.WriteHeader(status)
				_, _ = w.Write(data[:prefix])
				w.(http.Flusher).Flush()
				select {
				case <-release:
					_, _ = w.Write(data[prefix:])
				case <-r.Context().Done():
				}
			}))
			defer origin.Close()
			h := newLowMemEnv(t, origin.URL)
			defer h.CloseAllIdleConnections()
			front := httptest.NewServer(h)
			defer front.Close()
			client := front.Client()
			client.Timeout = 2 * time.Second
			req, _ := http.NewRequest(http.MethodGet, front.URL+latencyStreamPath, nil)
			if rg != "" {
				req.Header.Set("Range", rg)
			}
			started := time.Now()
			res, err := client.Do(req)
			if err != nil {
				t.Fatal(err)
			}
			defer res.Body.Close()
			if res.Header.Get("X-Accel-Buffering") != "no" {
				t.Error("missing nginx streaming hint")
			}
			if res.StatusCode != status || res.Header.Get("Content-Range") != cr || res.ContentLength != int64(tc.size) {
				t.Fatalf("unexpected response: %d %v", res.StatusCode, res.Header)
			}
			buf := make([]byte, prefix)
			if _, err := io.ReadFull(res.Body, buf); err != nil {
				t.Fatal(err)
			}
			t.Logf("first %d bytes: %s", prefix, time.Since(started))
			close(release)
			tail, err := io.ReadAll(res.Body)
			if err != nil || !bytes.Equal(buf, data[:prefix]) || !bytes.Equal(tail, data[prefix:]) {
				t.Fatalf("corrupt playback: tail=%d err=%v", len(tail), err)
			}
		})
	}
}

func TestPlaybackShortConnectionsReuseOrigin(t *testing.T) {
	var connections atomic.Int32
	origin := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Close {
			t.Error("client Connection: close reached origin")
		}
		http.ServeContent(w, r, "video.mp4", time.Time{}, bytes.NewReader([]byte("abcdef")))
	}))
	origin.Config.ConnContext = func(ctx context.Context, _ net.Conn) context.Context {
		connections.Add(1)
		return ctx
	}
	origin.Start()
	defer origin.Close()
	h := newLowMemEnv(t, origin.URL)
	defer h.CloseAllIdleConnections()
	front := httptest.NewServer(h)
	defer front.Close()
	for i, want := range []string{"ab", "cd", "ef"} {
		req, _ := http.NewRequest(http.MethodGet, front.URL+latencyStreamPath, nil)
		req.Close = true
		req.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", 2*i, 2*i+1))
		res, err := front.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		got, err := io.ReadAll(res.Body)
		res.Body.Close()
		if err != nil || res.StatusCode != 206 || string(got) != want {
			t.Fatalf("range %d: %d %q %v", i, res.StatusCode, got, err)
		}
	}
	if n := connections.Load(); n != 1 {
		t.Fatalf("origin connections=%d want 1", n)
	}
}

// Simulate a write failure before net/http has cancelled the inbound request.
func TestPlaybackWriteFailureCancelsReadAhead(t *testing.T) {
	origin, _, release := stalledOrigin(t)
	h := newLowMemEnv(t, origin.URL)
	defer h.CloseAllIdleConnections()
	req := httptest.NewRequest(http.MethodGet, latencyStreamPath, nil)
	done := make(chan struct{})
	go func() {
		defer close(done)
		h.ServeHTTP(&failingWriteResponseWriter{err: io.ErrClosedPipe}, req)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Error("read-ahead stalled after client write failure")
	}
	close(release)
	<-done
}

func TestPlaybackRepeatedResume(t *testing.T) {
	var calls atomic.Int32
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := 2 * int(calls.Add(1))
		if start > 6 || r.Header.Get("Range") != fmt.Sprintf("bytes=%d-7", start) {
			t.Errorf("unexpected range %q at %d", r.Header.Get("Range"), start)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if start > 2 && r.Header.Get("If-Range") != `"v1"` {
			t.Error("lost validator on resume")
		}
		w.Header().Set("Content-Type", "video/mp4")
		w.Header().Set("ETag", `"v1"`)
		w.Header().Set("Content-Length", fmt.Sprint(8-start))
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-7/10", start))
		w.WriteHeader(http.StatusPartialContent)
		// First two replies deliberately end before the advertised length.
		_, _ = io.WriteString(w, "0123456789"[start:start+2])
	}))
	defer origin.Close()
	h := newLowMemEnv(t, origin.URL)
	defer h.CloseAllIdleConnections()
	req := httptest.NewRequest(http.MethodGet, latencyStreamPath, nil)
	req.Header.Set("Range", "bytes=2-7")
	w := &playbackFlushRecorder{ResponseRecorder: httptest.NewRecorder()}
	h.ServeHTTP(w, req)
	if w.Code != 206 || w.Body.String() != "234567" || calls.Load() != 3 || w.flushes != 3 {
		t.Fatalf("code=%d body=%q calls=%d flushes=%d", w.Code, w.Body.String(), calls.Load(), w.flushes)
	}
}

type playbackFlushRecorder struct {
	*httptest.ResponseRecorder
	flushes int
}

func (w *playbackFlushRecorder) Flush() {
	w.flushes++
	w.ResponseRecorder.Flush()
}

func TestPlaybackFlushExcludesMetadata(t *testing.T) {
	for _, contentType := range []string{"application/json", "image/jpeg", "application/vnd.apple.mpegurl"} {
		req := httptest.NewRequest(http.MethodGet, latencyStreamPath, nil)
		res := bytesResponse(http.StatusOK, []byte("metadata"), http.Header{"Content-Type": {contentType}})
		res.Request = req
		markStreamResumeCandidate(res, "playback")
		w := httptest.NewRecorder()
		(&Handler{}).sendResponse(w, req, res)
		if w.Flushed || w.Header().Get("X-Accel-Buffering") != "" || w.Body.String() != "metadata" {
			t.Errorf("unexpected streaming behavior for %s", contentType)
		}
	}
}
