package proxy

import (
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// A long playback can stall many times. Every stall that follows forwarded
// bytes must be repaired, no matter how many stalls came before it.
func TestPlaybackResumeSurvivesManyStalls(t *testing.T) {
	t.Setenv("PROXY_RESUME_IDLE_MS", "0")
	const total, chunk = 20, 4
	const data = "0123456789abcdefghij"
	var calls atomic.Int32
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := int(calls.Add(1))
		start := (n - 1) * chunk
		if start >= total {
			t.Errorf("unexpected extra request #%d", n)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "video/mp4")
		w.Header().Set("Accept-Ranges", "bytes")
		w.Header().Set("ETag", `"v1"`)
		if r.Header.Get("Range") != fmt.Sprintf("bytes=%d-%d", start, total-1) {
			t.Errorf("request #%d: range=%q", n, r.Header.Get("Range"))
		}
		if start > 0 {
			if r.Header.Get("If-Range") != `"v1"` {
				t.Errorf("resume #%d: range=%q if-range=%q", n, r.Header.Get("Range"), r.Header.Get("If-Range"))
			}
		}
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, total-1, total))
		w.Header().Set("Content-Length", fmt.Sprint(total-start))
		w.WriteHeader(http.StatusPartialContent)
		// End the body early: the client sees fewer bytes than Content-Length
		// promised, exactly like an origin connection that dropped mid-stream.
		_, _ = io.WriteString(w, data[start:start+chunk])
	}))
	defer origin.Close()
	h := newLowMemEnv(t, origin.URL)
	defer h.CloseAllIdleConnections()
	front := httptest.NewServer(h)
	defer front.Close()
	client := front.Client()
	client.Timeout = 5 * time.Second
	req, _ := http.NewRequest("GET", front.URL+latencyStreamPath, nil)
	req.Header.Set("Range", "bytes=0-19")
	res, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	got, err := io.ReadAll(res.Body)
	if err != nil || string(got) != data || calls.Load() != 5 {
		t.Fatalf("body=%q err=%v calls=%d", got, err, calls.Load())
	}
}

// The idle watchdog must cover every attempt. The third and later replacement
// streams used to fall back to the socket deadline, so a stalled origin hung
// the player for tens of seconds before the resume could even be tried.
func TestPlaybackResumeIdleWatchdogOnEveryAttempt(t *testing.T) {
	t.Setenv("PROXY_RESUME_IDLE_MS", "500")
	const total, chunk = 20, 4
	const data = "0123456789abcdefghij"
	var calls atomic.Int32
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := int(calls.Add(1))
		start := (n - 1) * chunk
		if start >= total {
			t.Errorf("unexpected extra request #%d", n)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "video/mp4")
		w.Header().Set("Accept-Ranges", "bytes")
		w.Header().Set("ETag", `"v1"`)
		if r.Header.Get("Range") != fmt.Sprintf("bytes=%d-%d", start, total-1) {
			t.Errorf("request #%d: range=%q", n, r.Header.Get("Range"))
		}
		if start > 0 {
			if r.Header.Get("If-Range") != `"v1"` {
				t.Errorf("resume #%d: range=%q if-range=%q", n, r.Header.Get("Range"), r.Header.Get("If-Range"))
			}
		}
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, total-1, total))
		w.Header().Set("Content-Length", fmt.Sprint(total-start))
		w.WriteHeader(http.StatusPartialContent)
		_, _ = io.WriteString(w, data[start:start+chunk])
		w.(http.Flusher).Flush()
		if start+chunk >= total {
			return
		}
		<-r.Context().Done()
	}))
	defer origin.Close()
	h := newLowMemEnv(t, origin.URL)
	defer h.CloseAllIdleConnections()
	front := httptest.NewServer(h)
	defer front.Close()
	client := front.Client()
	client.Timeout = 5 * time.Second
	req, _ := http.NewRequest("GET", front.URL+latencyStreamPath, nil)
	req.Header.Set("Range", "bytes=0-19")
	res, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	got, err := io.ReadAll(res.Body)
	if err != nil || string(got) != data || calls.Load() != 5 {
		t.Fatalf("body=%q err=%v calls=%d", got, err, calls.Load())
	}
}

// Three replacement attempts in a row that deliver nothing end the resume
// loop; bytes delivered by an attempt reset the failure streak instead.
func TestPlaybackResumeStopsAfterConsecutiveZeroProgressFailures(t *testing.T) {
	t.Setenv("PROXY_RESUME_IDLE_MS", "0")
	const total = 8
	var calls atomic.Int32
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := int(calls.Add(1))
		w.Header().Set("Content-Type", "video/mp4")
		w.Header().Set("Accept-Ranges", "bytes")
		w.Header().Set("ETag", `"v1"`)
		if n == 1 {
			w.Header().Set("Content-Range", "bytes 0-7/8")
			w.Header().Set("Content-Length", fmt.Sprint(total))
			w.WriteHeader(http.StatusPartialContent)
			_, _ = io.WriteString(w, "abc")
			return
		}
		if r.Header.Get("Range") != "bytes=3-7" || r.Header.Get("If-Range") != `"v1"` {
			t.Errorf("resume #%d: range=%q if-range=%q", n, r.Header.Get("Range"), r.Header.Get("If-Range"))
		}
		w.Header().Set("Content-Range", "bytes 3-7/8")
		w.Header().Set("Content-Length", "5")
		w.WriteHeader(http.StatusPartialContent)
		// Declared five bytes, sent none.
	}))
	defer origin.Close()
	h := newLowMemEnv(t, origin.URL)
	defer h.CloseAllIdleConnections()
	front := httptest.NewServer(h)
	defer front.Close()
	client := front.Client()
	client.Timeout = 5 * time.Second
	req, _ := http.NewRequest("GET", front.URL+latencyStreamPath, nil)
	req.Header.Set("Range", "bytes=0-7")
	res, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	got, err := io.ReadAll(res.Body)
	if err == nil {
		t.Fatal("expected a truncated stream error")
	}
	if string(got) != "abc" || calls.Load() != 4 {
		t.Fatalf("body=%q calls=%d want body=abc calls=4", got, calls.Load())
	}
}

type resumeErrReader struct{ err error }

func (r resumeErrReader) Read([]byte) (int, error) { return 0, r.err }

// A replacement request that fails in transport is retried with backoff; the
// stream still completes once the origin answers.
func TestPlaybackResumeRetriesTransportFailure(t *testing.T) {
	req := httptest.NewRequest("GET", "http://origin.example/stream.mkv", nil)
	w := &playbackFlushRecorder{ResponseRecorder: httptest.NewRecorder()}
	initial := &http.Response{
		Request: req, StatusCode: 200, ContentLength: 8,
		Header: http.Header{
			"Content-Type":  {"video/x-matroska"},
			"Etag":          {`"v1"`},
			"Accept-Ranges": {"bytes"},
		},
		Body: io.NopCloser(io.MultiReader(strings.NewReader("ab"), resumeErrReader{io.ErrUnexpectedEOF})),
	}
	var attempts atomic.Int32
	attachUpstreamClient(initial, &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
		if r.Header.Get("Range") != "bytes=2-7" || r.Header.Get("If-Range") != `"v1"` {
			t.Errorf("range=%q if-range=%q", r.Header.Get("Range"), r.Header.Get("If-Range"))
		}
		if attempts.Add(1) == 1 {
			return nil, io.ErrUnexpectedEOF
		}
		headers := initial.Header.Clone()
		headers.Set("Content-Range", "bytes 2-7/8")
		return &http.Response{Request: r, StatusCode: 206, Header: headers, ContentLength: 6, Body: io.NopCloser(strings.NewReader("cdefgh"))}, nil
	})})
	markStreamResumeCandidate(initial, "playback")
	validator, _ := newStreamResumeValidator(initial.Header)
	plan := streamResumePlan{rangeStart: 0, rangeEnd: 7, resourceSize: 8, validator: validator}
	_, err := new(Handler).copyResponseBodyWithResume(w, req, initial, plan)
	if err != nil || w.Body.String() != "abcdefgh" || attempts.Load() != 2 {
		t.Fatalf("body=%q err=%v attempts=%d", w.Body.String(), err, attempts.Load())
	}
}
