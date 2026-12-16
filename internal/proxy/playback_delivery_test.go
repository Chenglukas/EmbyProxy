package proxy

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestPlaybackBrokenChunkedAudio(t *testing.T) {
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "audio/aac")
		_, _ = w.Write([]byte("partial"))
		w.(http.Flusher).Flush()
		panic(http.ErrAbortHandler)
	}))
	defer origin.Close()
	h := newLowMemEnv(t, origin.URL)
	defer h.CloseAllIdleConnections()
	front := httptest.NewServer(h)
	defer front.Close()
	res, err := front.Client().Get(front.URL + "/lowmem/live/42.aac")
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	data, err := io.ReadAll(res.Body)
	if string(data) != "partial" || !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("truncated stream: %q, err=%v", data, err)
	}
}

type failedAudioFlush struct {
	*httptest.ResponseRecorder
	first chan struct{}
}

func (w *failedAudioFlush) FlushError() error {
	if !w.Flushed {
		w.Flush()
		close(w.first)
		return nil
	}
	return io.ErrClosedPipe
}

func TestPlaybackFlushFailureStopsRead(t *testing.T) {
	h := newLowMemEnv(t, "http://origin.example")
	defer h.CloseAllIdleConnections()
	req := httptest.NewRequest("GET", latencyStreamPath, nil)
	reader, pipe := io.Pipe()
	defer reader.Close()
	defer pipe.Close()
	ctx, cancel := context.WithCancelCause(req.Context())
	defer cancel(nil)
	res := &http.Response{Request: req, StatusCode: 200, Header: http.Header{}, ContentLength: -1, Body: &cancelOnCloseBody{ReadCloser: reader, cancel: cancel}}
	markStreamResumeCandidate(res, "playback")
	w := &failedAudioFlush{httptest.NewRecorder(), make(chan struct{})}
	go func() {
		_, _ = pipe.Write([]byte("first"))
		select {
		case <-w.first:
		case <-ctx.Done():
			return
		}
		_, _ = pipe.Write([]byte("second"))
		select {
		case <-ctx.Done():
		case <-time.After(time.Second):
		}
		_ = pipe.Close()
	}()
	_, err := h.copyResponseBody(w, req, res)
	if !errors.Is(err, io.ErrClosedPipe) || ctx.Err() == nil {
		t.Fatalf("copy=%v cancellation=%v", err, ctx.Err())
	}
}

func TestPlaybackFlushBeforeResume(t *testing.T) {
	req := httptest.NewRequest("GET", "http://origin.example/stream.m4a", nil)
	w := &playbackFlushRecorder{ResponseRecorder: httptest.NewRecorder()}
	initial := &http.Response{
		Request: req, StatusCode: 200, ContentLength: 3,
		Header: http.Header{"Content-Type": {"audio/mp4"}, "Etag": {`"v1"`}},
		Body:   io.NopCloser(io.MultiReader(strings.NewReader("a"), strings.NewReader("b"))),
	}
	attachUpstreamClient(initial, &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
		// A slow replacement request must not hold back the preceding packet.
		if w.flushes != 2 || w.Body.String() != "ab" {
			t.Errorf("before resume: flushes=%d body=%q", w.flushes, w.Body.String())
		}
		headers := initial.Header.Clone()
		headers.Set("Content-Range", "bytes 2-2/3")
		return &http.Response{Request: r, StatusCode: 206, Header: headers, ContentLength: 1, Body: io.NopCloser(strings.NewReader("c"))}, nil
	})})
	markStreamResumeCandidate(initial, "playback")
	validator, _ := newStreamResumeValidator(initial.Header)
	plan := streamResumePlan{rangeEnd: 2, resourceSize: 3, validator: validator}
	_, err := new(Handler).copyResponseBodyWithResume(w, req, initial, plan)
	if err != nil || w.Body.String() != "abc" {
		t.Fatalf("body=%q err=%v", w.Body.String(), err)
	}
}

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

// Keep the next chunk gated: the player needs the complete audio packet
// even when the encoder has not yet produced any more data.
func TestPlaybackAudioPacketDelivery(t *testing.T) {
	for _, path := range []string{"/live/42.aac", "/emby/videos/1/hls1/42.m4s"} {
		t.Run(strings.TrimPrefix(path, "/"), func(t *testing.T) {
			packet := bytes.Repeat([]byte{0x42}, 6<<10)
			ready, done := make(chan struct{}), make(chan struct{})
			origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "audio/aac")
				_, _ = w.Write([]byte{1})
				w.(http.Flusher).Flush()
				select {
				case <-ready:
				case <-r.Context().Done():
					return
				}
				_, _ = w.Write(packet)
				w.(http.Flusher).Flush()
				select {
				case <-done:
				case <-r.Context().Done():
				}
			}))
			defer origin.Close()
			h := newLowMemEnv(t, origin.URL)
			defer h.CloseAllIdleConnections()
			front := httptest.NewServer(h)
			defer front.Close()
			defer close(done)
			client := front.Client()
			client.Timeout = 2 * time.Second
			res, err := client.Get(front.URL + "/lowmem" + path + "?AudioStreamIndex=2&StartTimeTicks=60000000")
			if err != nil {
				t.Fatal(err)
			}
			defer res.Body.Close()
			buf := make([]byte, len(packet))
			if _, err := io.ReadFull(res.Body, buf[:1]); err != nil || buf[0] != 1 {
				t.Fatalf("first byte: %v", err)
			}
			start := time.Now()
			close(ready)
			if n, err := io.ReadFull(res.Body, buf); err != nil || !bytes.Equal(buf, packet) {
				t.Fatalf("received %d/%d bytes: %v", n, len(packet), err)
			}
			t.Logf("full packet: %v", time.Since(start))
		})
	}
}

func TestHLSFullRangeAudio(t *testing.T) {
	const body = "#EXTM3U\n#EXT-X-MEDIA:TYPE=AUDIO,URI=\"/emby/audio/1/list.m3u8?AudioStreamIndex=3\"\n"
	for _, tc := range []struct {
		status int
		rg     string
	}{
		{200, "bytes=0-"}, {206, "bytes=0-"}, {200, "bytes=0-65535"}, {206, "bytes=0-65535"},
		{200, "bytes=00-"}, {206, "bytes=000-65535"},
	} {
		status := tc.status
		t.Run(fmt.Sprintf("%d/%s", status, tc.rg), func(t *testing.T) {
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
			req.Header.Set("Range", tc.rg)
			w := httptest.NewRecorder()
			h.ServeHTTP(w, req)
			want := strings.Replace(body, "/emby/", "/lowmem/emby/", 1)
			if w.Code != 200 || w.Body.String() != want || w.Header().Get("Content-Range") != "" || w.Header().Get("Content-Length") != fmt.Sprint(len(want)) {
				t.Fatalf("%d %q, range=%s", w.Code, w.Body.String(), w.Header().Get("Content-Range"))
			}
		})
	}
}

func TestHLSBoundedRangeSelection(t *testing.T) {
	for _, status := range []int{200, 206} {
		headers := http.Header{"Content-Type": {"application/vnd.apple.mpegurl"}}
		if status == 206 {
			headers.Set("Content-Range", "bytes 0-99/100")
		}
		res := &http.Response{StatusCode: status, Header: headers, ContentLength: 100}
		for _, rg := range []string{"bytes=0-99", "bytes=0-98", "bytes=1-99", "bytes=-100", "bytes=0-99,101-102"} {
			r := httptest.NewRequest("GET", "/master.m3u8", nil)
			r.Header.Set("Range", rg)
			if shouldRewriteHLS(r, res, headers, r.URL) != (rg == "bytes=0-99") {
				t.Errorf("unexpected selection for %d %s", status, rg)
			}
		}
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
