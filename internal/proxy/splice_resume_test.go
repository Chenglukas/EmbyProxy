package proxy

import (
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/iotest"
	"time"
)

// Exercise the user-space tail without requiring the Linux splice pump.
func TestSpliceResumeTailRetriesOnlyUpstream(t *testing.T) {
	for _, tc := range []struct {
		name   string
		closed bool
	}{
		{"truncated upstream", false},
		{"closed downstream", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ln, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
			if err != nil {
				t.Fatal(err)
			}
			defer ln.Close()
			peer, err := net.DialTimeout("tcp4", ln.Addr().String(), 5*time.Second)
			if err != nil {
				t.Fatal(err)
			}
			defer peer.Close()
			client, err := ln.AcceptTCP()
			if err != nil {
				t.Fatal(err)
			}
			defer client.Close()
			if tc.closed {
				client.Close()
			}

			calls := 0
			upstream := &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
				calls++
				h := make(http.Header)
				h.Set("ETag", `"v1"`)
				res := &http.Response{StatusCode: http.StatusPartialContent, Header: h, Request: req}
				if req.Header.Get("If-Range") != `"v1"` {
					t.Fatalf("unexpected If-Range: %v", req.Header)
				}
				switch req.Header.Get("Range") {
				case "bytes=3-9":
					h.Set("Content-Range", "bytes 3-9/10")
					res.ContentLength = 7
					res.Body = io.NopCloser(io.MultiReader(strings.NewReader("345"), iotest.ErrReader(io.ErrUnexpectedEOF)))
				case "bytes=6-9":
					h.Set("Content-Range", "bytes 6-9/10")
					res.ContentLength = 4
					res.Body = io.NopCloser(strings.NewReader("6789"))
				default:
					t.Fatalf("unexpected Range: %v", req.Header)
				}
				return res, nil
			})}
			initial := &http.Response{Request: httptest.NewRequest("GET", "http://example.test/v.mp4", nil), Header: make(http.Header)}
			initial.Header.Set("ETag", `"v1"`)
			attachUpstreamClient(initial, upstream)
			n, err := new(Handler).spliceResumeTail(client, initial, 3, 10)
			if tc.closed {
				if err == nil || n != 0 || calls != 1 {
					t.Fatalf("closed client: resumed=%d calls=%d err=%v", n, calls, err)
				}
				return
			}
			if err != nil || n != 7 || calls != 2 {
				t.Fatalf("resumed=%d calls=%d err=%v", n, calls, err)
			}
			client.Close()
			_ = peer.SetReadDeadline(time.Now().Add(5 * time.Second))
			got, err := io.ReadAll(peer)
			if err != nil || string(got) != "3456789" {
				t.Fatalf("tail=%q err=%v", got, err)
			}
		})
	}
}
