package proxy

import (
	"bytes"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestPlaybackSparseAudio(t *testing.T) {
	for _, size := range []int{4096, 1 << 20} {
		t.Run(fmt.Sprint(size), func(t *testing.T) {
			first, second := make(chan struct{}), make(chan struct{})
			origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "audio/mp4")
				w.Header().Set("Content-Length", fmt.Sprint(size))
				for i, ack := range []chan struct{}{first, second} {
					_, _ = w.Write([]byte{byte(i)})
					w.(http.Flusher).Flush()
					select {
					case <-ack:
					case <-r.Context().Done():
						return
					}
				}
				_, _ = w.Write(make([]byte, size-2))
			}))
			defer origin.Close()
			h := newLowMemEnv(t, origin.URL)
			defer h.CloseAllIdleConnections()
			front := httptest.NewServer(h)
			defer front.Close()
			client := front.Client()
			client.Timeout = 2 * time.Second
			res, err := client.Get(front.URL + "/lowmem/emby/Audio/1/stream.m4a")
			if err != nil {
				t.Fatal(err)
			}
			defer res.Body.Close()
			for i, ack := range []chan struct{}{first, second} {
				var data [1]byte
				start := time.Now()
				if _, err := io.ReadFull(res.Body, data[:]); err != nil || data[0] != byte(i) {
					t.Fatalf("chunk %d: %v (%d)", i, err, data[0])
				}
				t.Logf("chunk %d wait: %v", i, time.Since(start))
				close(ack)
			}
			if n, err := io.Copy(io.Discard, res.Body); err != nil || n != int64(size-2) {
				t.Fatalf("tail %d: %v", n, err)
			}
		})
	}
}

func TestHLSFullRangeAudio(t *testing.T) {
	const body = "#EXTM3U\n#EXT-X-MEDIA:TYPE=AUDIO,URI=\"/emby/audio/1/list.m3u8?AudioStreamIndex=3\"\n"
	for _, status := range []int{200, 206} {
		t.Run(fmt.Sprint(status), func(t *testing.T) {
			origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/vnd.apple.mpegurl")
				if status == 206 {
					w.Header().Set("Content-Range", fmt.Sprintf("bytes 0-%d/%d", len(body)-1, len(body)))
				}
				w.WriteHeader(status)
				_, _ = io.WriteString(w, body)
			}))
			defer origin.Close()
			h := newLowMemEnv(t, origin.URL)
			defer h.CloseAllIdleConnections()
			req := httptest.NewRequest("GET", "/lowmem/emby/videos/1/master.m3u8", nil)
			req.Header.Set("Range", "bytes=0-")
			w := httptest.NewRecorder()
			h.ServeHTTP(w, req)
			want := strings.Replace(body, "/emby/", "/lowmem/emby/", 1)
			if w.Code != 200 || w.Body.String() != want || w.Header().Get("Content-Range") != "" || w.Header().Get("Content-Length") != fmt.Sprint(len(want)) {
				t.Fatalf("%d %q, range=%s", w.Code, w.Body.String(), w.Header().Get("Content-Range"))
			}
		})
	}
}

func TestHLSPartialRangeAudio(t *testing.T) {
	const body = "#EXTM3U\n/emby/audio/1/list.m3u8\n"
	rg := fmt.Sprintf("bytes 0-%d/%d", len(body)-1, len(body)+15)
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/vnd.apple.mpegurl")
		w.Header().Set("Content-Range", rg)
		w.WriteHeader(http.StatusPartialContent)
		_, _ = io.WriteString(w, body)
	}))
	defer origin.Close()
	h := newLowMemEnv(t, origin.URL)
	defer h.CloseAllIdleConnections()
	req := httptest.NewRequest("GET", "/lowmem/emby/videos/1/master.m3u8", nil)
	req.Header.Set("Range", "bytes=0-")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	if w.Code != 206 || w.Body.String() != body || w.Header().Get("Content-Range") != rg {
		t.Fatalf("%d %q, range=%s", w.Code, w.Body.String(), w.Header().Get("Content-Range"))
	}
}

func TestPlaybackResumeIdleBoundaries(t *testing.T) {
	for raw, ms := range map[string]int{"": 5000, "0": 0, "499": 5000, "500": 500, "600000": 600000, "600001": 5000} {
		t.Setenv("PROXY_RESUME_IDLE_MS", raw)
		if got := resumeReadIdle(); got != time.Duration(ms)*time.Millisecond {
			t.Errorf("%q: %v", raw, got)
		}
	}
	aborted := make(chan struct{}, 1)
	r := &idleResumeReader{Reader: strings.NewReader("ab"), idle: 50 * time.Millisecond, abort: func() { aborted <- struct{}{} }}
	var p [1]byte
	if _, err := r.Read(p[:]); err != nil || p[0] != 'a' {
		t.Fatal(err)
	}
	select {
	case <-aborted:
		t.Fatal("idle cancellation during downstream pause")
	case <-time.After(100 * time.Millisecond):
	}
	if _, err := r.Read(p[:]); err != nil || p[0] != 'b' {
		t.Fatal(err)
	}
}

func TestPlaybackSilentOriginResume(t *testing.T) {
	t.Setenv("PROXY_RESUME_IDLE_MS", "500")
	var calls atomic.Int32
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "video/mp4")
		w.Header().Set("ETag", `"v1"`)
		if calls.Add(1) == 1 {
			w.Header().Set("Content-Length", "8")
			w.Header().Set("Content-Range", "bytes 0-7/8")
			w.WriteHeader(206)
			_, _ = io.WriteString(w, "abc")
			w.(http.Flusher).Flush()
			<-r.Context().Done()
			return
		}
		if r.Header.Get("Range") != "bytes=3-7" || r.Header.Get("If-Range") != `"v1"` {
			t.Error("wrong resume offset or version")
		}
		w.Header().Set("Content-Range", "bytes 3-7/8")
		w.WriteHeader(206)
		_, _ = io.WriteString(w, "defgh")
	}))
	defer origin.Close()
	h := newLowMemEnv(t, origin.URL)
	defer h.CloseAllIdleConnections()
	front := httptest.NewServer(h)
	defer front.Close()
	client := front.Client()
	client.Timeout = 2 * time.Second
	req, _ := http.NewRequest("GET", front.URL+latencyStreamPath, nil)
	req.Header.Set("Range", "bytes=0-7")
	start := time.Now()
	res, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	data, err := io.ReadAll(res.Body)
	t.Logf("elapsed=%v requests=%d", time.Since(start), calls.Load())
	if err != nil || string(data) != "abcdefgh" || calls.Load() != 2 {
		t.Fatalf("%q err=%v", data, err)
	}
}

func BenchmarkPlaybackDelivery(b *testing.B) {
	for _, size := range []int{4096, 96 << 10, 8 << 20} {
		b.Run(fmt.Sprint(size), func(b *testing.B) {
			payload := make([]byte, size)
			b.SetBytes(int64(size))
			b.ReportAllocs()
			for b.Loop() {
				reader := &bodyCopyReader{reader: bytes.NewReader(payload)}
				writer := &bodyCopyWriter{writer: io.Discard}
				n, re, we := copyStreamPipelinedHint(writer, reader, int64(size))
				if n != int64(size) || re != io.EOF || we != nil {
					b.Fatal(n, re, we)
				}
			}
		})
	}
}
