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

func TestHLSReferences(t *testing.T) {
	const untouched = "#EXTM3U\n#EXT-X-KEY:METHOD=AES-128,URI=\"https://cdn.example/key?x=1\"\n" +
		"//cdn.example/a.ts\n../video.ts\n/node/secret/ready.ts\n# /comment.ts\n"
	const upstream = "https://upstream.example/mount"
	const absolute = upstream + "/a%20b.ts?z=%2B&a=2#part"
	const input = untouched + "#EXT-X-MAP:URI=\"/mount/init.mp4\"\n/mount/part.m4s\n" + absolute
	const common = untouched + "#EXT-X-MAP:URI=\"/node/secret/init.mp4\"\n/node/secret/part.m4s\n"
	for direct, want := range map[bool]string{false: common + "/node/secret/a%20b.ts?z=%2B&a=2#part", true: common + absolute} {
		node := storage.Node{Target: upstream, DirectExternal: direct}
		got := rewriteHLS([]byte(input), "/node/secret", node)
		if string(got) != want || string(rewriteHLS(got, "/node/secret", node)) != want {
			t.Errorf("DirectExternal=%v: got %q, want %q", direct, got, want)
		}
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
