package proxy

import (
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"

	"embyproxy/internal/storage"
)

func TestHLSAudioThroughHandler(t *testing.T) {
	const audio = "/emby/Videos/1/audio.m3u8?AudioStreamIndex=2&AudioCodec=aac&v=a%2Bb"
	const segment = "/emby/Videos/1/hls1/a0.m4s?AudioStreamIndex=2"
	const prefix = "/node/secret"
	h := newProxyTestHandler(t, storage.Node{})
	h.playbackStreamClient = noRedirectClient(func(r *http.Request) (*http.Response, error) {
		switch r.URL.RequestURI() {
		case "/emby/Videos/1/master.m3u8":
			body := "#EXTM3U\r\n#EXT-X-MEDIA:TYPE=AUDIO,GROUP-ID=\"a\",URI=\"" + audio + "\"\r\n#EXT-X-STREAM-INF:BANDWIDTH=123,AUDIO=\"a\"\r\nvideo.m3u8\r\n"
			return bytesResponse(200, []byte(body), http.Header{"Content-Type": {"application/vnd.apple.mpegurl"}}), nil
		case audio:
			body := "#EXTM3U\n#EXTINF:4,\nhttps://upstream.example:443" + segment + "\n"
			return bytesResponse(200, gzipTestBody(t, body), http.Header{"Content-Encoding": {"gzip"}}), nil
		case segment:
			return bytesResponse(200, []byte("audio bytes"), http.Header{"Content-Type": {"audio/mp4"}}), nil
		default:
			t.Fatalf("unexpected upstream request: %s", r.URL)
			return nil, nil
		}
	})
	get := func(path string) string {
		t.Helper()
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "https://proxy.example"+path, nil))
		if w.Code != 200 {
			t.Fatalf("GET %s: %d %s", path, w.Code, w.Body.String())
		}
		if size := w.Header().Get("Content-Length"); size != "" && size != strconv.Itoa(w.Body.Len()) {
			t.Fatalf("Content-Length %s, received %d", size, w.Body.Len())
		}
		res := w.Result()
		defer res.Body.Close()
		body, _, err := readProxyRewriteResponseBody(res)
		if err != nil {
			t.Fatal(err)
		}
		return string(body)
	}
	master := get(prefix + "/emby/Videos/1/master.m3u8")
	_, uri, _ := strings.Cut(master, `URI="`)
	uri, _, _ = strings.Cut(uri, `"`)
	if uri != prefix+audio || !strings.HasSuffix(master, "\r\nvideo.m3u8\r\n") {
		t.Fatalf("bad audio or video route: %q", master)
	}
	playlist := get(uri)
	if playlist != "#EXTM3U\n#EXTINF:4,\n"+prefix+segment+"\n" {
		t.Fatalf("bad audio segment: %q", playlist)
	}
	if got := get(prefix + segment); got != "audio bytes" {
		t.Fatalf("segment: %q", got)
	}
}

func TestHLSFollowedRedirectResolvesVideoAlongsideAudio(t *testing.T) {
	const seek = "?StartTimeTicks=7500000&PlaySessionId=a%2Bb"
	const master = "#EXTM3U\n#EXT-X-MEDIA:TYPE=AUDIO,GROUP-ID=\"a\",URI=\"/mount/Audio/1/list.m3u8?AudioStreamIndex=2\"\n#EXT-X-STREAM-INF:BANDWIDTH=123,AUDIO=\"a\"\nvideo.m3u8" + seek + "\n"
	const timing = "#EXTM3U\n#EXT-X-MEDIA-SEQUENCE:42\n#EXT-X-DISCONTINUITY\n"
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.RequestURI() {
		case "/mount/Videos/1/master.m3u8":
			http.Redirect(w, r, "/mount/Videos/1/hls1/start/list.m3u8", http.StatusFound)
		case "/mount/Videos/1/hls1/start/list.m3u8":
			_, _ = w.Write([]byte(master))
		case "/mount/Videos/1/hls1/start/video.m3u8" + seek:
			http.Redirect(w, r, "../v/index.m3u8"+seek, http.StatusTemporaryRedirect)
		case "/mount/Videos/1/hls1/v/index.m3u8" + seek:
			_, _ = w.Write([]byte(timing + "#EXT-X-MAP:URI=\"../init.mp4\"\n#EXTINF:2,\n42.m4s" + seek + "\n#EXTINF:2,\n?part=43\n"))
		case "/mount/Videos/1/hls1/init.mp4", "/mount/Videos/1/hls1/v/42.m4s" + seek, "/mount/Videos/1/hls1/v/index.m3u8?part=43":
			_, _ = w.Write([]byte("ok"))
		default:
			http.NotFound(w, r)
		}
	}))
	defer origin.Close()
	h := newLowMemEnv(t, origin.URL+"/mount")
	defer h.CloseAllIdleConnections()
	get := func(uri string) string {
		t.Helper()
		r := httptest.NewRequest("GET", "http://proxy.example"+uri, nil)
		r.Header.Set("Range", "bytes=0-")
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != 200 {
			t.Fatalf("%s: %d", uri, w.Code)
		}
		return w.Body.String()
	}
	const root = "/lowmem/Videos/1/hls1/"
	video := root + "start/video.m3u8" + seek
	want := strings.Replace(strings.Replace(master, "/mount/Audio/", "/lowmem/Audio/", 1), "video.m3u8"+seek, video, 1)
	if got := get("/lowmem/Videos/1/master.m3u8"); got != want {
		t.Fatalf("master: %q; want %q", got, want)
	}
	init, first, second := root+"init.mp4", root+"v/42.m4s"+seek, root+"v/index.m3u8?part=43"
	want = timing + "#EXT-X-MAP:URI=\"" + init + "\"\n#EXTINF:2,\n" + first + "\n#EXTINF:2,\n" + second + "\n"
	if got := get(video); got != want {
		t.Fatalf("video: %q; want %q", got, want)
	}
	for _, uri := range []string{init, first, second} {
		if got := get(uri); got != "ok" {
			t.Fatalf("%s: %q", uri, got)
		}
	}
}

func TestHLSReferences(t *testing.T) {
	const untouched = "#EXTM3U\n#EXT-X-KEY:METHOD=AES-128,URI=\"https://cdn.example/key?x=1\"\n" +
		"//cdn.example/a.ts\n../video.ts\n/node/secret/ready.ts\n# /comment.ts\n"
	const upstream = "https://upstream.example/mount"
	const absolute = upstream + "/a%20b.ts?z=%2B&a=2#part"
	const input = untouched + "#EXT-X-MAP:URI=\"/mount/init.mp4\"\n/mount/part.m4s\n" + absolute
	const common = untouched + "#EXT-X-MAP:URI=\"/node/secret/init.mp4\"\n/node/secret/part.m4s\n"
	for direct, want := range map[bool]string{false: common + "/node/secret/a%20b.ts?z=%2B&a=2#part", true: common + absolute} {
		node := storage.Node{Target: upstream, DirectExternal: direct}
		got := rewriteHLS([]byte(input), "/node/secret", node, nil)
		if string(got) != want || string(rewriteHLS(got, "/node/secret", node, nil)) != want {
			t.Errorf("DirectExternal=%v: got %q, want %q", direct, got, want)
		}
	}
}

func TestHLSRedirectKeepsExternalAndOpaqueURIs(t *testing.T) {
	final := httptest.NewRequest("GET", "https://upstream.example/live/v/list.m3u8?notInherited=1", nil).URL
	node := storage.Node{Target: "https://upstream.example"}
	const keep = "#EXTM3U\n#EXT-X-KEY:METHOD=SAMPLE-AES,URI=\"skd://asset/key\"\n//cdn.example/1.ts\nhttps://cdn.example/2.ts\n"
	const audio = `#EXT-X-MEDIA:TYPE=AUDIO,URI="../audio/list.m3u8?AudioStreamIndex=2"`
	const want = keep + `#EXT-X-MEDIA:TYPE=AUDIO,URI="/node/secret/live/audio/list.m3u8?AudioStreamIndex=2"`
	got := rewriteHLS([]byte(keep+audio), "/node/secret", node, final)
	if string(got) != want {
		t.Fatalf("redirected: %q; want %q", got, want)
	}
}

func TestHLSChunkedRange(t *testing.T) {
	const raw = "#EXTM3U\n#EXT-X-MEDIA:TYPE=AUDIO,URI=\"/audio/1/list.m3u8\"\n"
	rewritten := strings.Replace(raw, "/audio/", "/lowmem/audio/", 1)
	for _, tc := range []struct {
		name, rg string
		total    int
		want     string
	}{
		{"full", "bytes=0-65535", 0, rewritten},
		{"short-probe", "bytes=0-5", 0, raw},
		{"exact", "bytes=0-65535", len(raw), rewritten},
		{"truncated", "bytes=0-65535", len(raw) + 8, ""},
		{"overlong", "bytes=0-", len(raw) - 1, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if tc.total > 0 {
					w.Header().Set("Content-Range", "bytes 0-"+strconv.Itoa(tc.total-1)+"/"+strconv.Itoa(tc.total))
					w.WriteHeader(206)
				}
				w.(http.Flusher).Flush()
				_, _ = w.Write([]byte(raw))
			}))
			defer origin.Close()
			h := newLowMemEnv(t, origin.URL)
			defer h.CloseAllIdleConnections()
			r := httptest.NewRequest("GET", "/lowmem/videos/1/master.m3u8", nil)
			r.Header.Set("Range", tc.rg)
			w := httptest.NewRecorder()
			h.ServeHTTP(w, r)
			if tc.want == "" {
				if w.Code != http.StatusBadGateway {
					t.Fatalf("invalid span returned %d %q", w.Code, w.Body.String())
				}
			} else if w.Code != 200 || w.Body.String() != tc.want {
				t.Fatalf("got %d %q, want %q", w.Code, w.Body.String(), tc.want)
			}
		})
	}
}

func TestHLSResponseSelection(t *testing.T) {
	for _, tc := range []struct {
		method      string
		status      int
		rangeHeader string
		mime        string
		want        bool
	}{
		{"GET", 200, "", "audio/x-mpegurl; charset=utf-8", true},
		{"GET", 200, "", "application/dash+xml", false},
		{"GET", 200, "bytes=0-", "application/x-mpegurl", true},
		{"GET", 200, "bytes=0-10", "application/x-mpegurl", false},
		{"GET", 206, "bytes=0-", "application/x-mpegurl", false},
		{"HEAD", 200, "", "application/x-mpegurl", false},
		{"GET", 206, "", "application/x-mpegurl", false},
	} {
		r := httptest.NewRequest(tc.method, "https://upstream.example/Audio/1/universal", nil)
		r.Header.Set("Range", tc.rangeHeader)
		res := &http.Response{StatusCode: tc.status, Request: r}
		headers := http.Header{"Content-Type": {tc.mime}}
		if shouldRewriteHLS(r, res, headers, r.URL) != tc.want {
			t.Errorf("unexpected rewrite selection: %+v", tc)
		}
		res.Request = httptest.NewRequest(tc.method, "https://cdn.example/hls.m3u8", nil)
		if shouldRewriteHLS(r, res, headers, r.URL) {
			t.Errorf("cross-host redirect rewritten: %+v", tc)
		}
	}
}
