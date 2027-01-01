package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"embyproxy/internal/capture"
	"embyproxy/internal/config"
	"embyproxy/internal/logging"
	"embyproxy/internal/proxy"
	"embyproxy/internal/requestlog"
	"embyproxy/internal/storage"
)

type failingFlushRecorder struct{ *httptest.ResponseRecorder }

func (failingFlushRecorder) FlushError() error { return os.ErrDeadlineExceeded }

func TestStatusWriterFlushError(t *testing.T) {
	w := &statusWriter{ResponseWriter: failingFlushRecorder{httptest.NewRecorder()}}
	if err := http.NewResponseController(w).Flush(); err != os.ErrDeadlineExceeded {
		t.Fatalf("Flush() = %v, want %v", err, os.ErrDeadlineExceeded)
	}
	recorder := httptest.NewRecorder()
	w.ResponseWriter = recorder
	if err := http.NewResponseController(w).Flush(); err != nil || !recorder.Flushed {
		t.Fatalf("legacy Flush: err=%v flushed=%t", err, recorder.Flushed)
	}
}

func TestShouldPrintVersion(t *testing.T) {
	tests := []struct {
		name string
		args []string
		want bool
	}{
		{name: "long flag", args: []string{"--version"}, want: true},
		{name: "short flag", args: []string{"-v"}, want: true},
		{name: "command", args: []string{"version"}, want: true},
		{name: "no args", args: nil, want: false},
		{name: "serve arg", args: []string{"serve"}, want: false},
		{name: "extra args", args: []string{"--version", "extra"}, want: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := shouldPrintVersion(tt.args); got != tt.want {
				t.Fatalf("shouldPrintVersion(%v) = %v, want %v", tt.args, got, tt.want)
			}
		})
	}
}

func TestRequestMiddlewareWritesAccessLogByDefault(t *testing.T) {
	log := logging.New("debug", true)
	handler := requestMiddleware(log, nil, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("ok"))
	}))

	handler.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/admin", nil))

	entries := log.Entries(10)
	if len(entries) != 2 {
		t.Fatalf("entries len = %d, want 2", len(entries))
	}
	for _, entry := range entries {
		if entry.Scope != "access" {
			t.Fatalf("scope = %q, want access", entry.Scope)
		}
	}
	for _, want := range []string{"event=requestStarted", "method=GET", "uri=/admin"} {
		if !strings.Contains(entries[0].Line, want) {
			t.Fatalf("request started log line = %q, want %q", entries[0].Line, want)
		}
	}
	for _, want := range []string{"event=requestFinished", "method=GET", "uri=/admin"} {
		if !strings.Contains(entries[1].Line, want) {
			t.Fatalf("request finished log line = %q, want %q", entries[1].Line, want)
		}
	}
	if startedID, finishedID := logField(t, entries[0].Line, "id"), logField(t, entries[1].Line, "id"); startedID != finishedID {
		t.Fatalf("request id mismatch: started=%q finished=%q", startedID, finishedID)
	}
	if !strings.Contains(entries[1].Line, "totalMs=") {
		t.Fatalf("access log line = %q, want totalMs field", entries[1].Line)
	}
	if strings.Contains(entries[1].Line, " ms=") {
		t.Fatalf("access log line kept generic ms field: %q", entries[1].Line)
	}
}

func logField(t *testing.T, line, key string) string {
	t.Helper()
	prefix := key + "="
	for _, part := range strings.Fields(line) {
		if strings.HasPrefix(part, prefix) {
			return strings.TrimPrefix(part, prefix)
		}
	}
	t.Fatalf("log line = %q, want field %q", line, key)
	return ""
}

func TestRequestMiddlewareWritesBodyTimingAccessFields(t *testing.T) {
	log := logging.New("debug", true)
	handler := requestMiddleware(log, nil, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		proxy.SetAccessLogField(r.Context(), "responseReadyMs", int64(5))
		proxy.MarkAccessLogResponseBodyStart(r.Context(), time.Now())
		time.Sleep(time.Millisecond)
		_, _ = w.Write([]byte("ok"))
	}))

	handler.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/emby/videos/1/stream.mkv", nil))

	entries := log.Entries(10)
	if len(entries) != 2 {
		t.Fatalf("entries len = %d, want 2", len(entries))
	}
	if !strings.Contains(entries[0].Line, "event=requestStarted") {
		t.Fatalf("first access log line = %q, want requestStarted", entries[0].Line)
	}
	for _, want := range []string{"totalMs=", "responseReadyMs=5", "bodyMs="} {
		if !strings.Contains(entries[1].Line, want) {
			t.Fatalf("access log line = %q, want %q", entries[1].Line, want)
		}
	}
	for _, old := range []string{" ms=", "targetMs=", "targetHeaderMs="} {
		if strings.Contains(entries[1].Line, old) {
			t.Fatalf("access log line kept old timing field %q: %q", old, entries[1].Line)
		}
	}
}

func TestRequestMiddlewareKeepsClientIPWhenRequestContextIsCanceled(t *testing.T) {
	log := logging.New("debug", true)
	store, err := storage.New(filepath.Join(t.TempDir(), "test.db"))
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	t.Cleanup(func() {
		_ = store.Close()
	})

	cfg := storage.DefaultSystemConfig()
	cfg.TrustProxy = true
	if err := store.KV().Put(context.Background(), "system:config", cfg); err != nil {
		t.Fatalf("Put() error = %v", err)
	}

	reqCtx, cancel := context.WithCancel(context.Background())
	handler := requestMiddleware(log, store, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		cancel()
		_, _ = w.Write([]byte("ok"))
	}))
	req := httptest.NewRequest(http.MethodGet, "/emby/videos/1/original.mkv", nil).WithContext(reqCtx)
	req.RemoteAddr = "172.19.0.1:54321"
	req.Header.Set("X-Forwarded-For", "203.0.113.42")

	handler.ServeHTTP(httptest.NewRecorder(), req)

	entries := log.Entries(10)
	if len(entries) != 2 {
		t.Fatalf("entries len = %d, want 2", len(entries))
	}
	for _, entry := range entries {
		if !strings.Contains(entry.Line, "ip=203.0.113.42") {
			t.Fatalf("access log line = %q, want forwarded client IP", entry.Line)
		}
		if strings.Contains(entry.Line, "ip=172.19.0.1") {
			t.Fatalf("access log fell back to docker bridge IP: %q", entry.Line)
		}
	}
}

func TestRequestMiddlewareSuppressesMarkedAccessLog(t *testing.T) {
	log := logging.New("info", true)
	handler := requestMiddleware(log, nil, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requestlog.SuppressAccessLog(r.Context())
		_, _ = w.Write([]byte("ok"))
	}))

	handler.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodPost, "/admin/api", nil))

	if entries := log.Entries(10); len(entries) != 0 {
		t.Fatalf("entries len = %d, want 0: %+v", len(entries), entries)
	}
}

func TestEntryRoutesSetTrafficCaptureStage(t *testing.T) {
	ctx := context.Background()
	cwd := t.TempDir()
	store, err := storage.New(filepath.Join(cwd, "proxy.db"))
	if err != nil {
		t.Fatalf("storage.New() error = %v", err)
	}
	t.Cleanup(func() {
		_ = store.Close()
	})
	sys := storage.DefaultSystemConfig()
	sys.TrafficCaptureEnabled = true
	sys.TrafficCaptureFile = "data/traffic-captures.jsonl"
	if err := store.SaveSystemConfig(ctx, sys); err != nil {
		t.Fatalf("SaveSystemConfig() error = %v", err)
	}
	mux := http.NewServeMux()
	registerRoutes(mux, http.NotFoundHandler(), http.NotFoundHandler(), http.NotFoundHandler())
	handler := capture.New(config.Config{CWD: cwd}, store, logging.New("silent", false)).Middleware(mux)

	rootRec := httptest.NewRecorder()
	handler.ServeHTTP(rootRec, httptest.NewRequest(http.MethodGet, "/", nil))
	if rootRec.Code != http.StatusFound {
		t.Fatalf("root status = %d, want %d", rootRec.Code, http.StatusFound)
	}
	faviconRec := httptest.NewRecorder()
	handler.ServeHTTP(faviconRec, httptest.NewRequest(http.MethodGet, "/favicon.ico", nil))
	if faviconRec.Code != http.StatusNoContent {
		t.Fatalf("favicon status = %d, want %d", faviconRec.Code, http.StatusNoContent)
	}

	records, err := capture.ReadJSONL(filepath.Join(cwd, "data", "traffic-captures.jsonl"))
	if err != nil {
		t.Fatalf("ReadJSONL() error = %v", err)
	}
	if len(records) != 2 {
		t.Fatalf("records len = %d, want 2", len(records))
	}
	assertCaptureRouteMeta(t, records[0], "admin", "admin-redirect", "/", http.StatusFound)
	assertCaptureRouteMeta(t, records[1], "admin", "favicon", "/favicon.ico", http.StatusNoContent)
}

func assertCaptureRouteMeta(t *testing.T, record capture.Record, mode, stage, inboundURL string, status int) {
	t.Helper()
	if record.Mode != mode || record.Stage != stage || record.InboundURL != inboundURL || record.Status != status {
		t.Fatalf("record = %+v, want mode=%q stage=%q inboundURL=%q status=%d", record, mode, stage, inboundURL, status)
	}
}

func TestHealthzHandlerIsLightweightAndKeepsTokenCheck(t *testing.T) {
	tests := []struct {
		name       string
		method     string
		token      string
		wantStatus int
		wantBody   string
	}{
		{name: "healthy", method: http.MethodGet, token: "a-valid-admin-token", wantStatus: http.StatusOK, wantBody: "ok\n"},
		{name: "healthy head", method: http.MethodHead, token: "a-valid-admin-token", wantStatus: http.StatusOK, wantBody: ""},
		{name: "missing token", method: http.MethodGet, token: "", wantStatus: http.StatusInternalServerError, wantBody: "unhealthy\n"},
		{name: "default token", method: http.MethodGet, token: "change-me-please", wantStatus: http.StatusInternalServerError, wantBody: "unhealthy\n"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mux := http.NewServeMux()
			registerRoutes(mux, healthzHandler(config.Config{AdminToken: tt.token}), http.NotFoundHandler(), http.NotFoundHandler())
			rec := httptest.NewRecorder()
			mux.ServeHTTP(rec, httptest.NewRequest(tt.method, "/healthz", nil))
			if rec.Code != tt.wantStatus {
				t.Fatalf("status = %d, want %d", rec.Code, tt.wantStatus)
			}
			if rec.Body.String() != tt.wantBody {
				t.Fatalf("body = %q, want %q", rec.Body.String(), tt.wantBody)
			}
			if got := rec.Header().Get("Cache-Control"); got != "no-store" {
				t.Fatalf("Cache-Control = %q, want no-store", got)
			}
			if rec.Body.Len() > 16 {
				t.Fatalf("healthz body is %d bytes, want a lightweight response", rec.Body.Len())
			}
		})
	}

	mux := http.NewServeMux()
	registerRoutes(mux, healthzHandler(config.Config{AdminToken: "a-valid-admin-token"}), http.NotFoundHandler(), http.NotFoundHandler())
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/healthz", nil))
	if rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("POST status = %d, want %d", rec.Code, http.StatusMethodNotAllowed)
	}
	if got := rec.Header().Get("Allow"); got != "GET, HEAD" {
		t.Fatalf("Allow = %q, want GET, HEAD", got)
	}
}

func TestRequestStartedAccessLogRequiresDebugLevel(t *testing.T) {
	log := logging.New("info", true)
	handler := requestMiddleware(log, nil, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("ok"))
	}))
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/node/emby/System/Ping", nil))
	entries := log.Entries(10)
	if len(entries) != 1 || entries[0].Scope != "access" || !strings.Contains(entries[0].Line, "event=requestFinished") {
		t.Fatalf("info-level access entries = %+v, want only requestFinished", entries)
	}
	for _, entry := range entries {
		if strings.Contains(entry.Line, "requestStarted") {
			t.Fatalf("info level recorded requestStarted noise: %q", entry.Line)
		}
	}
}

func TestHealthzProbeIsSuppressedFromAccessLog(t *testing.T) {
	log := logging.New("info", true)
	handler := requestMiddleware(log, nil, healthzHandler(config.Config{AdminToken: "a-valid-admin-token"}))
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	if rec.Code != http.StatusOK || rec.Body.String() != "ok\n" {
		t.Fatalf("healthz = %d %q", rec.Code, rec.Body.String())
	}
	if entries := log.Entries(10); len(entries) != 0 {
		t.Fatalf("health probe produced access log entries: %+v", entries)
	}
}

func TestFaviconAccessLogIsDebugOnly(t *testing.T) {
	for _, level := range []string{"info", "debug"} {
		t.Run(level, func(t *testing.T) {
			log := logging.New(level, true)
			mux := http.NewServeMux()
			registerRoutes(mux, healthzHandler(config.Config{AdminToken: "a-valid-admin-token"}), http.NotFoundHandler(), http.NotFoundHandler())
			handler := requestMiddleware(log, nil, mux)
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/favicon.ico", nil))
			if rec.Code != http.StatusNoContent {
				t.Fatalf("favicon status = %d, want 204", rec.Code)
			}
			entries := log.Entries(10)
			if level == "info" {
				if len(entries) != 0 {
					t.Fatalf("favicon produced info-level access entries: %+v", entries)
				}
				return
			}
			foundFinished := false
			for _, entry := range entries {
				if entry.Scope == "access" && entry.Level == "debug" && strings.Contains(entry.Line, "event=requestFinished") {
					foundFinished = true
				}
			}
			if !foundFinished {
				t.Fatalf("debug level did not record favicon requestFinished: %+v", entries)
			}
		})
	}
}

func TestRequestMiddlewareUsesQuerylessRequestURI(t *testing.T) {
	log := logging.New("debug", true)
	historyPath := filepath.Join(t.TempDir(), "console-logs.jsonl")
	if err := log.EnableHistory(historyPath, logging.DefaultHistoryEntriesFile, 1); err != nil {
		t.Fatalf("EnableHistory() error = %v", err)
	}
	t.Cleanup(func() { _ = log.Close() })
	handler := requestMiddleware(log, nil, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requestlog.SetRequestURI(r.Context(), "/node/<secret>/emby/Items?X-Emby-Token=<redacted>")
		_, _ = w.Write([]byte("ok"))
	}))

	handler.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/node/raw-secret/emby/Items?X-Emby-Token=token", nil))

	entries := log.Entries(10)
	if len(entries) != 2 {
		t.Fatalf("entries len = %d, want 2", len(entries))
	}
	for _, entry := range entries {
		for _, blocked := range []string{"raw-secret", "token", "?"} {
			if strings.Contains(entry.Line, blocked) {
				t.Fatalf("access log kept query or sensitive data %q: %q", blocked, entry.Line)
			}
		}
		if !strings.Contains(entry.Line, "/node/<secret>/emby/Items") {
			t.Fatalf("access log line = %q, want queryless URI", entry.Line)
		}
	}
	if err := log.Close(); err != nil {
		t.Fatalf("Close() error = %v", err)
	}
	history, err := os.ReadFile(historyPath)
	if err != nil {
		t.Fatalf("ReadFile() error = %v", err)
	}
	for _, blocked := range []string{"raw-secret", "token", "?"} {
		if strings.Contains(string(history), blocked) {
			t.Fatalf("history log kept query or sensitive data %q: %q", blocked, string(history))
		}
	}
}

func TestProxyRequestLogsClientUpstreamAndFinishLifecycle(t *testing.T) {
	log := logging.New("debug", true)
	ctx := context.Background()
	store, err := storage.New(filepath.Join(t.TempDir(), "proxy.db"))
	if err != nil {
		t.Fatalf("storage.New() error = %v", err)
	}
	t.Cleanup(func() {
		_ = store.Close()
	})
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Range", "bytes 0-4/5")
		w.Header().Set("Content-Length", "5")
		w.WriteHeader(http.StatusPartialContent)
		_, _ = w.Write([]byte("hello"))
	}))
	t.Cleanup(upstream.Close)
	if err := store.SaveNode(ctx, "admin", storage.Node{Name: "node", Secret: "raw-secret", Target: upstream.URL}); err != nil {
		t.Fatalf("SaveNode() error = %v", err)
	}
	proxyHandler := proxy.New(config.Config{CWD: t.TempDir()}, store, nil, log)
	handler := requestMiddleware(log, store, proxyHandler)
	req := httptest.NewRequest(http.MethodGet, "/node/raw-secret/emby/videos/1/original.mkv?api_key=token", nil)
	req.Header.Set("Range", "bytes=0-")

	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusPartialContent {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusPartialContent)
	}
	entries := log.Entries(10)
	if len(entries) != 3 {
		t.Fatalf("entries len = %d, want 3: %+v", len(entries), entries)
	}
	wants := [][]string{
		{"event=requestStarted", "[access]", "node=node", "range=\"bytes=0-\""},
		{"event=upstreamReady", "[proxy]", "node=node", "range=\"bytes=0-\"", "contentRange=\"bytes 0-4/5\""},
		{"event=requestFinished", "[access]", "range=\"bytes=0-\"", "contentRange=\"bytes 0-4/5\""},
	}
	for i, wantParts := range wants {
		for _, want := range wantParts {
			if !strings.Contains(entries[i].Line, want) {
				t.Fatalf("entry %d line = %q, want %q", i, entries[i].Line, want)
			}
		}
		if strings.Contains(entries[i].Line, "raw-secret") || strings.Contains(entries[i].Line, "token") {
			t.Fatalf("entry %d leaked sensitive data: %q", i, entries[i].Line)
		}
	}
}

func TestRequestFinishedLineContainsPlaybackNetworkAndCopyDiagnostics(t *testing.T) {
	log := logging.New("info", true)
	ctx := context.Background()
	store, err := storage.New(filepath.Join(t.TempDir(), "proxy.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	payload := strings.Repeat("a", 1<<20)
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "video/mp4")
		w.Header().Set("Content-Range", "bytes 0-1048575/1048576")
		w.Header().Set("Content-Length", "1048576")
		w.WriteHeader(http.StatusPartialContent)
		_, _ = w.Write([]byte(payload))
	}))
	defer upstream.Close()
	if err := store.SaveNode(ctx, "admin", storage.Node{Name: "node", Secret: "secret", Target: upstream.URL}); err != nil {
		t.Fatal(err)
	}
	proxyHandler := proxy.New(config.Config{CWD: t.TempDir()}, store, nil, log)
	handler := requestMiddleware(log, store, proxyHandler)
	req := httptest.NewRequest(http.MethodGet, "/node/secret/emby/videos/1/original.mkv", nil)
	req.Header.Set("Range", "bytes=0-")
	req.Header.Set("User-Agent", "PlaybackDiag/1.0")
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusPartialContent || rec.Body.Len() != len(payload) {
		t.Fatalf("response = %d len=%d", rec.Code, rec.Body.Len())
	}
	var line string
	for _, entry := range log.Entries(20) {
		if entry.Scope == "access" && strings.Contains(entry.Line, "event=requestFinished") {
			line = entry.Line
		}
	}
	if line == "" {
		t.Fatalf("requestFinished line missing: %+v", log.Entries(20))
	}
	for _, want := range []string{
		"requestKind=stream", "clientUA=PlaybackDiag/1.0",
		"upstreamAttempts=1", "connReused=false", "upstreamProto=HTTP/1.1",
		"upstreamTTFBMs=", "copyMs=", "throughputBps=",
		"upstreamReadBytes=1048576", "downstreamWriteBytes=1048576",
		"streamCopyMode=", "responseReadyMs=", "bodyMs=",
	} {
		if !strings.Contains(line, want) {
			t.Fatalf("requestFinished line missing %q:\n%s", want, line)
		}
	}
	if strings.Contains(line, "api_key=") || strings.Contains(line, "token=") {
		t.Fatalf("requestFinished leaked credentials: %s", line)
	}
}
