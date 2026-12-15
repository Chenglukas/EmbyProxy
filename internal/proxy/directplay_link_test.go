package proxy

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/tls"
	"encoding/base64"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"embyproxy/internal/config"
	"embyproxy/internal/storage"
)

func testDirectPlayHandler() *Handler {
	return &Handler{cfg: config.Config{AdminToken: "test-admin-token"}}
}

func TestDirectPlayLinkRoundTripHidesUpstream(t *testing.T) {
	h := testDirectPlayHandler()
	target := "https://provider.example/emby/videos/42/original.mkv?api_key=supersecrettoken"

	token, err := h.sealDirectPlayTarget(target)
	if err != nil {
		t.Fatalf("seal: %v", err)
	}
	if strings.Contains(token, "provider.example") || strings.Contains(token, "supersecret") {
		t.Fatalf("token leaks the upstream target: %s", token)
	}
	got, err := h.openDirectPlayTarget(token)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	if got != target {
		t.Fatalf("round trip = %q, want %q", got, target)
	}
}

func TestDirectPlayLinkRejectsTamperedToken(t *testing.T) {
	h := testDirectPlayHandler()
	token, err := h.sealDirectPlayTarget("https://provider.example/emby/videos/1/original.mkv")
	if err != nil {
		t.Fatal(err)
	}
	if len(token) < 8 {
		t.Fatalf("suspiciously short token: %s", token)
	}
	tampered := token[:len(token)-4] + "AAAA"
	if _, err := h.openDirectPlayTarget(tampered); err == nil {
		t.Fatal("tampered token was accepted")
	}
	if _, err := h.openDirectPlayTarget("not-base64!!"); err == nil {
		t.Fatal("garbage token was accepted")
	}
	if _, err := h.openDirectPlayTarget(""); err == nil {
		t.Fatal("empty token was accepted")
	}
}

func TestDirectPlayLinkRejectsExpiredPayload(t *testing.T) {
	h := testDirectPlayHandler()
	block, err := aes.NewCipher(h.directPlaySealKey())
	if err != nil {
		t.Fatal(err)
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		t.Fatal(err)
	}
	nonce := make([]byte, gcm.NonceSize())
	expiredAt := time.Now().Add(-2 * directPlayLinkTTL).UnixMilli()
	plain := "https://provider.example/emby/videos/1/original.mkv\n" + strconv.FormatInt(expiredAt, 10)
	token := base64.RawURLEncoding.EncodeToString(gcm.Seal(nonce, nonce, []byte(plain), nil))

	if _, err := h.openDirectPlayTarget(token); err == nil {
		t.Fatal("expired link was accepted")
	}
}

func TestDirectPlaySelfLinkPointsAtProxy(t *testing.T) {
	h := testDirectPlayHandler()
	r, err := http.NewRequest(http.MethodGet, "https://proxy.example/emby/videos/1/original.mkv", nil)
	if err != nil {
		t.Fatal(err)
	}
	r.Host = "proxy.example"
	// A request that reached the proxy over TLS carries a non-nil TLS state; that
	// is what requestSelfOrigin keys the scheme on.
	r.TLS = &tls.ConnectionState{}
	node := storage.Node{Name: "upstream", Secret: "abc123"}
	parsed := parsedRoute{Name: "upstream"}

	link, ok := h.directPlaySelfLink(r, node, parsed, "https://provider.example/emby/videos/1/original.mkv?api_key=tok")
	if !ok {
		t.Fatal("self link was not built")
	}
	wantPrefix := "https://proxy.example/upstream/abc123" + directPlayLinkPath + "/"
	if !strings.HasPrefix(link, wantPrefix) {
		t.Fatalf("self link = %q, want prefix %q", link, wantPrefix)
	}
	if strings.Contains(link, "provider.example") {
		t.Fatalf("self link leaks the upstream host: %s", link)
	}
	token := strings.TrimPrefix(link, wantPrefix)
	target, err := h.openDirectPlayTarget(token)
	if err != nil {
		t.Fatalf("self link token does not open: %v", err)
	}
	if !strings.Contains(target, "provider.example") {
		t.Fatalf("opened target = %q, want the upstream url", target)
	}
}

func TestDirectPlaySkipsManifests(t *testing.T) {
	h := newProxyTestHandler(t, storage.Node{DirectPlay: storage.DirectPlayRedirect})
	h.playbackStreamClient = noRedirectClient(func(r *http.Request) (*http.Response, error) {
		return bytesResponse(http.StatusOK, []byte("#EXTM3U\n"), nil), nil
	})
	for _, path := range []string{"/emby/videos/1/stream.m3u8", "/emby/audio/1/stream.MPD", "/emby/videos/1/original.M3U8"} {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "https://proxy.example/node/secret"+path+"?Static=true", nil))
		if w.Code != http.StatusOK {
			t.Errorf("%s: got %d, want proxied 200", path, w.Code)
		}
	}
}

func TestDirectPlayPathCoverage(t *testing.T) {
	cases := map[string]bool{
		"/emby/videos/1/stream.mkv":              true,
		"/emby/videos/1/stream":                  true,
		"/emby/audio/2/original.mp3":             true,
		"/emby/play/video/3":                     true,
		"/emby/play/audio/4":                     true,
		"/emby/items/5/download":                 true,
		"/emby/items/5/file":                     true,
		"/emby/videos/1/stream.mkv/master.m3u8":  false,
		"/emby/videos/1/stream.mkv/hls1/seg0.ts": false,
		"/emby/Items/1/PlaybackInfo":             false,
	}
	for path, want := range cases {
		if got := directPlayPathRE.MatchString(strings.ToLower(path)); got != want {
			t.Fatalf("directPlayPathRE(%q) = %v, want %v", path, got, want)
		}
	}
}
