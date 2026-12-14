package proxy

import (
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"embyproxy/internal/storage"
)

func mustParseURL(t *testing.T, raw string) *url.URL {
	t.Helper()
	u, err := url.Parse("https://upstream.example" + raw)
	if err != nil {
		t.Fatal(err)
	}
	return u
}

// Some upstreams expose /play/video/{id} instead of the standard
// /videos/{id}/stream form and answer it with a 302 to a sibling media host.
// Treating it as a plain API call routed it through the strict direct-host
// allowlist, so every playback attempt ended as 403 Forbidden direct host while
// the rest of the site kept working.
func TestPlayEndpointIsPlayback(t *testing.T) {
	yes := []string{
		"/emby/play/video/01M904NWKNNMDTQNFQMP87XV60",
		"/node/secret/emby/play/video/01M904NWKNNMDTQNFQMP87XV60",
		"/emby/play/audio/01M904NWKNNMDTQNFQMP87XV60",
		"/emby/play/music/01M904NWKNNMDTQNFQMP87XV60",
	}
	for _, path := range yes {
		if !isPlaybackPath(path) {
			t.Fatalf("isPlaybackPath(%q) = false, want true", path)
		}
		if !isPlaybackStreamRequest(httptest.NewRequest(http.MethodGet, path, nil), mustParseURL(t, path)) {
			t.Fatalf("isPlaybackStreamRequest(GET, %q) = false, want true", path)
		}
	}

	no := []string{
		"/emby/playlists",
		"/emby/playback/info",
		"/emby/Users/1/Items",
	}
	for _, path := range no {
		if isPlaybackEndpointPath(path) {
			t.Fatalf("isPlaybackEndpointPath(%q) = true, want false", path)
		}
	}
	if isPlaybackStreamRequest(httptest.NewRequest(http.MethodGet, "/emby/playlists", nil), mustParseURL(t, "/emby/playlists")) {
		t.Fatal("/emby/playlists must not be treated as a playback stream")
	}
}

// The playback request must reach the streaming client (redirect-following,
// resumable, counted as playback) rather than the plain no-redirect client that
// rejects the CDN redirect as a forbidden direct host.
func TestPlayEndpointUsesPlaybackStreamClient(t *testing.T) {
	for _, uri := range []string{
		"/node/secret/emby/play/video/01M904NWKNNMDTQNFQMP87XV60",
		"/node/secret/emby/play/audio/01M904NWKNNMDTQNFQMP87XV60",
	} {
		t.Run(uri, func(t *testing.T) {
			h := newProxyTestHandler(t, storage.Node{
				Name:   "node",
				Secret: "secret",
				Target: "https://v1.uhdnow.com/",
			})

			var upstreamURL string
			var upstreamRange string
			h.playbackStreamClient = &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
				upstreamURL = req.URL.String()
				upstreamRange = req.Header.Get("Range")
				return bytesResponse(http.StatusPartialContent, []byte("video"), http.Header{
					"Accept-Ranges":  []string{"bytes"},
					"Content-Range":  []string{"bytes 0-4/5"},
					"Content-Type":   []string{"video/mp4"},
					"Content-Length": []string{"5"},
				}), nil
			})}
			h.noRedirectClient = failRoundTripClient(t, "plain client must not serve "+uri)
			h.defaultFollowClient = failRoundTripClient(t, "default follow client must not serve "+uri)
			h.playbackActionClient = failRoundTripClient(t, "playback action client must not serve "+uri)
			h.imageFollowClient = failRoundTripClient(t, "image client must not serve "+uri)
			h.rawDirectClient = failRoundTripClient(t, "raw direct client must not serve "+uri)

			req := httptest.NewRequest(http.MethodGet, "https://proxy.example"+uri, nil)
			req.Header.Set("Range", "bytes=0-")
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)

			if rec.Code != http.StatusPartialContent {
				t.Fatalf("status = %d, want %d; body = %q", rec.Code, http.StatusPartialContent, rec.Body.String())
			}
			if !strings.Contains(upstreamURL, "/emby/play/") {
				t.Fatalf("upstream URL = %q, want the play endpoint on the node target", upstreamURL)
			}
			if upstreamRange != "bytes=0-" {
				t.Fatalf("upstream Range = %q, want bytes=0-", upstreamRange)
			}
			if rec.Header().Get("Accept-Ranges") != "bytes" {
				t.Fatalf("Accept-Ranges = %q, want bytes", rec.Header().Get("Accept-Ranges"))
			}
		})
	}
}

// A playback redirect normally hops from the API host to a sibling media host.
// Exact host matching rejected that hop; sharing the registrable domain is the
// signal that the two hosts belong to the same site.
func TestSameSiteHost(t *testing.T) {
	tests := []struct {
		a, b string
		want bool
	}{
		{"v1-vod1.uhdnow.com", "v1.uhdnow.com", true},
		{"v1-vod1.uhdnow.com:8443", "v1.uhdnow.com", true},
		{"cdn.example.co.uk", "api.example.co.uk", true},
		{"vod.example.com.cn", "api.example.com.cn", true},
		{"evil.example.net", "v1.uhdnow.com", false},
		{"uhdnow.com.evil.example", "v1.uhdnow.com", false},
		{"foo.github.io", "bar.github.io", false},
		{"a.pages.dev", "b.pages.dev", false},
		{"x.azurewebsites.net", "y.azurewebsites.net", false},
		{"10.0.0.1", "10.0.0.1", false},
		{"10.0.0.1", "v1.uhdnow.com", false},
		{"localhost", "localhost", false},
	}
	for _, tt := range tests {
		if got := sameSiteHost(tt.a, tt.b); got != tt.want {
			t.Fatalf("sameSiteHost(%q, %q) = %v, want %v", tt.a, tt.b, got, tt.want)
		}
	}
}

func TestRegistrableDomain(t *testing.T) {
	tests := map[string]string{
		"v1-vod1.uhdnow.com":     "uhdnow.com",
		"v1.uhdnow.com:443":      "uhdnow.com",
		"cdn.example.co.uk":      "example.co.uk",
		"a.b.c.example.com":      "example.com",
		"example.com":            "example.com",
		"com":                    "",
		"192.168.1.1":            "",
		"[::1]:8080":             "",
		"":                       "",
	}
	for host, want := range tests {
		if got := registrableDomain(host); got != want {
			t.Fatalf("registrableDomain(%q) = %q, want %q", host, got, want)
		}
	}
}
