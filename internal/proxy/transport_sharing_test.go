package proxy

import (
	"net/http"
	"testing"

	"embyproxy/internal/config"
	"embyproxy/internal/logging"
)

// The redirect policy is a property of each client, not of its sockets. API,
// image and plain requests hit the same upstream hosts, so they should warm the
// same connection pool instead of keeping three idle pools alive on a small box.
func TestStandardClientsShareTransportAndKeepPlaybackPoolsSeparate(t *testing.T) {
	h := New(config.Config{}, nil, nil, logging.New("silent", false))

	shared := h.noRedirectClient.Transport
	if shared == nil {
		t.Fatal("noRedirectClient has no transport")
	}
	if h.defaultFollowClient.Transport != shared {
		t.Fatal("defaultFollowClient should share the standard transport")
	}
	if h.imageFollowClient.Transport != shared {
		t.Fatal("imageFollowClient should share the standard transport")
	}
	if h.playbackActionClient.Transport == nil || h.playbackActionClient.Transport == shared {
		t.Fatal("playback actions should keep a dedicated transport")
	}
	if h.playbackStreamClient.Transport == nil || h.playbackStreamClient.Transport == shared {
		t.Fatal("playback streams should keep a dedicated transport")
	}
	if h.playbackStreamProbeClient.Transport != h.playbackStreamClient.Transport {
		t.Fatal("playback stream probes should share the stream transport")
	}
	if h.rawDirectClient.Transport == shared {
		t.Fatal("raw direct requests should keep a dedicated transport")
	}
}

// Go disables TLS session resumption for clients unless a cache is supplied.
// Upstream links are long-haul, so every reconnect should resume, not redo a
// full handshake.
func TestProxyTransportsEnableTLSSessionResumption(t *testing.T) {
	h := New(config.Config{}, nil, nil, logging.New("silent", false))
	clients := map[string]*http.Client{
		"noRedirect":    h.noRedirectClient,
		"defaultFollow": h.defaultFollowClient,
		"imageFollow":   h.imageFollowClient,
		"playbackAct":   h.playbackActionClient,
		"playback":      h.playbackStreamClient,
		"rawDirect":     h.rawDirectClient,
	}
	for name, client := range clients {
		tr, ok := client.Transport.(*http.Transport)
		if !ok {
			t.Fatalf("%s: transport is %T, want *http.Transport", name, client.Transport)
		}
		if tr.TLSClientConfig == nil || tr.TLSClientConfig.ClientSessionCache == nil {
			t.Fatalf("%s: TLS session cache is not configured", name)
		}
		if tr.ForceAttemptHTTP2 {
			// ForceAttemptHTTP2 only yields HTTP/2 when the config does not
			// pin a conflicting NextProtos list.
			for _, proto := range tr.TLSClientConfig.NextProtos {
				if proto != "" && proto != "h2" && proto != "http/1.1" {
					t.Fatalf("%s: unexpected ALPN protocol %q", name, proto)
				}
			}
		}
	}
}
