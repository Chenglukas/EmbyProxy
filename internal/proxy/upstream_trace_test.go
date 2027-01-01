package proxy

import (
	"bytes"
	"context"
	"crypto/tls"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
	"time"

	"embyproxy/internal/config"
	"embyproxy/internal/logging"
)

func TestUpstreamTraceRecordsNetworkPhasesAndConnectionReuse(t *testing.T) {
	origin := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "video/mp4")
		_, _ = io.WriteString(w, "ok")
	}))
	defer origin.Close()
	transport := &http.Transport{TLSClientConfig: &tls.Config{InsecureSkipVerify: true}}
	client := &http.Client{Transport: transport}
	defer client.CloseIdleConnections()
	h := New(config.Config{}, newProxyTestStore(t), nil, logging.New("silent", false))
	target, err := url.Parse(origin.URL + "/emby/videos/1/stream.mp4")
	if err != nil {
		t.Fatal(err)
	}
	fetch := func() map[string]any {
		t.Helper()
		ctx := WithAccessLogFields(context.Background())
		res, err := h.doFetch(ctx, client, target, http.MethodGet, http.Header{}, nil)
		if err != nil {
			t.Fatal(err)
		}
		_, _ = io.Copy(io.Discard, res.Body)
		_ = res.Body.Close()
		return AccessLogFields(ctx)
	}

	first := fetch()
	if first["upstreamAttempts"] != 1 || first["upstreamNewConns"] != 1 || first["connReused"] != false {
		t.Fatalf("first fetch connection fields = %v", first)
	}
	if first["upstreamTTFBMs"] == nil || first["upstreamAddr"] == nil || first["upstreamProto"] == nil {
		t.Fatalf("first fetch missing network diagnostics: %v", first)
	}
	if first["tlsVersion"] == nil || first["tlsResumed"] != false {
		t.Fatalf("first fetch TLS diagnostics = %v", first)
	}
	time.Sleep(20 * time.Millisecond)
	second := fetch()
	if second["upstreamAttempts"] != 1 || second["upstreamNewConns"] != 0 || second["connReused"] != true {
		t.Fatalf("second fetch connection fields = %v", second)
	}
	if idle, ok := second["connIdleMs"].(int64); !ok || idle <= 0 {
		t.Fatalf("reused connection idle time = %v, want >0", second["connIdleMs"])
	}
	if second["upstreamAddr"] == nil || second["tlsVersion"] == nil {
		t.Fatalf("reused fetch missing address/TLS diagnostics: %v", second)
	}
	if len(second["upstreamProto"].(string)) == 0 {
		t.Fatal("upstream protocol missing")
	}
}

func TestStreamRequestLogsKindAndTransferSummary(t *testing.T) {
	data := make([]byte, 4<<20)
	for i := range data {
		data[i] = byte(i % 251)
	}
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("ETag", `"log-test-v1"`)
		w.Header().Set("Content-Type", "video/mp4")
		http.ServeContent(w, r, "v.mp4", time.Time{}, bytes.NewReader(data))
	}))
	defer origin.Close()
	h := newLowMemEnv(t, origin.URL)
	defer h.CloseAllIdleConnections()
	ctx := WithAccessLogFields(context.Background())
	req := httptest.NewRequest(http.MethodGet, "http://proxy.example/lowmem/emby/videos/1/stream.mp4", nil).WithContext(ctx)
	req.Header.Set("Range", "bytes=0-")
	req.Header.Set("User-Agent", "LogTest/1.0")
	req.Header.Set("X-Emby-Client", "LogTest")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusPartialContent || rec.Body.Len() != len(data) {
		t.Fatalf("stream response = %d len=%d", rec.Code, rec.Body.Len())
	}
	fields := AccessLogFields(ctx)
	if fields["requestKind"] != "stream" || fields["streamCopyMode"] == nil {
		t.Fatalf("request kind/copy mode missing: %v", fields)
	}
	if fields["clientUA"] != "LogTest/1.0" || fields["clientName"] != "LogTest" {
		t.Fatalf("client diagnostics missing: %v", fields)
	}
	if fields["copyMs"] == nil || fields["throughputBps"] == nil {
		t.Fatalf("copy timing/throughput missing: %v", fields)
	}
	if b, ok := fields["upstreamReadBytes"].(int64); !ok || b != int64(len(data)) {
		t.Fatalf("upstreamReadBytes = %v, want %d", fields["upstreamReadBytes"], len(data))
	}
	if b, ok := fields["downstreamWriteBytes"].(int64); !ok || b != int64(len(data)) {
		t.Fatalf("downstreamWriteBytes = %v, want %d", fields["downstreamWriteBytes"], len(data))
	}
	if fields["copyReadCalls"] == nil || fields["copyWriteCalls"] == nil {
		t.Fatalf("copy call counters missing: %v", fields)
	}
	if fields["upstreamAttempts"] != 1 || fields["connReused"] == nil || fields["upstreamTTFBMs"] == nil || fields["upstreamProto"] == nil {
		t.Fatalf("upstream network diagnostics missing: %v", fields)
	}
	if fields["responseReadyMs"] == nil || fields["firstReadMs"] == nil {
		t.Fatalf("phase timings missing: %v", fields)
	}
}
