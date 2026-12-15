package proxy

import (
	"context"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"embyproxy/internal/storage"
)

const testCloudMedia = "https://cdn.115.com/file.mkv?sign=a%2Bb&part=1"

func TestSmartPlayRoutes(t *testing.T) {
	for _, tc := range []struct {
		name      string
		redirects []string
		status    int
		route     string
	}{
		{"partial", nil, 206, "proxy"},
		{"full", nil, 200, "proxy"},
		{"cloud", []string{testCloudMedia}, 302, "cloud115"},
		{"multiple hops", []string{"/playback/relay", "https://cdn.example/file", testCloudMedia}, 302, "cloud115"},
		{"ordinary CDN", []string{"https://cdn.example/file?domain=115.com"}, 206, "proxy"},
		{"notice", []string{"/_gl_notice/over_limit.mp4"}, 200, "restricted"},
		{"notice via CDN", []string{"/_gl_notice/over_limit.mp4", testCloudMedia}, 200, "restricted"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newProxyTestHandler(t, storage.Node{DirectPlay: storage.DirectPlaySmart, DirectExternal: true})
			calls := 0
			h.playbackStreamClient = &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
				calls++
				if r.Header.Get("Range") != "bytes=5-" {
					t.Fatalf("lost range at hop %d", calls)
				}
				if r.URL.Host != "upstream.example" && r.Header.Get("X-Emby-Token") != "" {
					t.Fatal("identity sent cross-host")
				}
				var res *http.Response
				if calls <= len(tc.redirects) {
					res = textResponse(302, "", http.Header{"Location": {tc.redirects[calls-1]}})
				} else {
					if tc.status == 302 {
						t.Fatal("cloud file fetched by proxy")
					}
					res = bytesResponse(tc.status, []byte("video"), http.Header{"Content-Type": {"video/mp4"}})
					if tc.status == 206 {
						res.Header.Set("Content-Range", "bytes 5-9/10")
					}
				}
				res.Request = r
				return res, nil
			})}
			ctx := WithAccessLogFields(context.Background())
			req := httptest.NewRequest("GET", "https://proxy.example/node/secret/emby/Videos/1/stream.mkv?Static=true", nil).WithContext(ctx)
			req.Header.Set("Range", "bytes=5-")
			req.Header.Set("X-Emby-Token", "test-only")
			rr := httptest.NewRecorder()
			h.ServeHTTP(rr, req)
			if rr.Code != tc.status || AccessLogFields(ctx)["playbackRoute"] != tc.route {
				t.Fatalf("status %d, fields %+v", rr.Code, AccessLogFields(ctx))
			}
			if tc.status == 302 {
				if calls != len(tc.redirects) || rr.Header().Get("Location") != testCloudMedia || rr.Header().Get("Cache-Control") != "no-store" {
					t.Fatalf("calls=%d headers=%v", calls, rr.Header())
				}
			} else if calls != len(tc.redirects)+1 || rr.Body.String() != "video" || rr.Header().Get("Location") != "" {
				t.Fatalf("calls=%d body=%q", calls, rr.Body.String())
			}
			if tc.status == 206 && rr.Header().Get("Content-Range") != "bytes 5-9/10" {
				t.Fatal("lost Content-Range")
			}
		})
	}
}

func TestSmartPlayMediaSources(t *testing.T) {
	h := newProxyTestHandler(t, storage.Node{DirectPlay: storage.DirectPlaySmart})
	h.playbackActionClient = &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
		return bytesResponse(200, []byte(`{"MediaSources":[{"DirectStreamUrl":"`+testCloudMedia+`","StreamUrl":"https://a.anxia.com/x","TranscodingUrl":"https://cdn.115.com/file.mp4"},{"StreamUrl":"https://cdn.115.com/file.mp4","RequiredHttpHeaders":{"Referer":"test"}},{"StreamUrl":"https://cdn.example/115.com"}]}`), http.Header{"Content-Type": {"application/json"}}), nil
	})}
	h.rawDirectClient = failRoundTripClient(t, "direct link must not download the file")
	serve := func(raw string) *httptest.ResponseRecorder {
		rr := httptest.NewRecorder()
		h.ServeHTTP(rr, httptest.NewRequest("GET", raw, nil))
		return rr
	}
	res := serve("https://proxy.example/node/secret/emby/Items/1/PlaybackInfo")
	if res.Code != 200 {
		t.Fatalf("playback info: %d", res.Code)
	}
	items := decodeJSONMap(t, res.Body.Bytes())["MediaSources"].([]any)
	first := items[0].(map[string]any)
	for _, raw := range []any{first["TranscodingUrl"], items[1].(map[string]any)["StreamUrl"], items[2].(map[string]any)["StreamUrl"]} {
		if !strings.Contains(raw.(string), "/__raw__?") {
			t.Fatalf("expected proxy, got %q", raw)
		}
	}
	for field, want := range map[string]string{"DirectStreamUrl": testCloudMedia, "StreamUrl": "https://a.anxia.com/x"} {
		raw := first[field].(string)
		if !strings.HasPrefix(raw, "https://proxy.example/node/secret/__cloud__?") {
			t.Fatalf("expected signed cloud link, got %q", raw)
		}
		if out := serve(raw); out.Code != 302 || out.Header().Get("Location") != want {
			t.Fatalf("%s: %d %v", field, out.Code, out.Header())
		}
		if out := serve(raw + "&extra=1"); out.Code != 410 {
			t.Fatalf("invalid link: %d", out.Code)
		}
	}
	other := h.signedRawLink("https://proxy.example", "/node/secret", testCloudMedia)
	if out := serve(strings.Replace(other, "/__raw__?", "/__cloud__?", 1)); out.Code != 410 {
		t.Fatalf("wrong scope: %d", out.Code)
	}
}

func TestSmartPlayProxyAccounting(t *testing.T) {
	h := newProxyTestHandler(t, storage.Node{DirectPlay: storage.DirectPlaySmart})
	if pool := h.upstreamPoolName(smartStreamClient(h.playbackStreamClient)); pool != upstreamPoolPlaybackStream {
		t.Fatalf("smart stream pool = %s", pool)
	}
	h.rawDirectClient = &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
		return bytesResponse(200, []byte("video"), http.Header{"Content-Type": {"video/mp4"}}), nil
	})}
	ctx := WithAccessLogFields(context.Background())
	raw := h.signedRawLink("https://proxy.example", "/node/secret", "https://8.8.8.8/movie.mp4")
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, httptest.NewRequest("GET", raw, nil).WithContext(ctx))
	if rr.Code != 200 || rr.Body.String() != "video" || AccessLogFields(ctx)["playbackRoute"] != "proxy" {
		t.Fatalf("proxy response %d, fields %v", rr.Code, AccessLogFields(ctx))
	}
	link := h.signedMediaLink("https://proxy.example", "/node/secret", cloudLinkPath, testCloudMedia)
	if prefix := rawRoutePrefixFromRequest(httptest.NewRequest("GET", link, nil)); prefix != "/node/secret" {
		t.Fatalf("cached link proxy prefix = %s", prefix)
	}
}

func TestSmartPlayTarget(t *testing.T) {
	for _, raw := range []string{"https://115.com.invalid/video", "https://not115.com/file", "https://cdn.115.com:123/a", "https://a.115.com/x.m3u8", "https://a.115.com/x?Api_Key=test", "https://a.115.com/_gl_notice/over_limit.mp4", "https://a.115.com/dash/file", "https://user@a.115.com/v"} {
		u, err := url.Parse(raw)
		if err != nil || cloud115Target(u) {
			t.Errorf("unexpected target %q (err=%v)", raw, err)
		}
	}
	res := textResponse(302, "", http.Header{"Location": {testCloudMedia}})
	if got := withRedirectLocationLogField(res, nil)["location"]; got != "https://cdn.115.com" {
		t.Fatalf("logged location: %v", got)
	}
}
