package main

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"runtime"
	"strconv"
	"syscall"
	"time"

	"embyproxy/internal/admin"
	"embyproxy/internal/auth"
	"embyproxy/internal/buildinfo"
	"embyproxy/internal/capture"
	"embyproxy/internal/config"
	"embyproxy/internal/identity"
	"embyproxy/internal/keepalive"
	"embyproxy/internal/logging"
	"embyproxy/internal/memlimit"
	"embyproxy/internal/nettune"
	"embyproxy/internal/proxy"
	"embyproxy/internal/requestlog"
	"embyproxy/internal/scheduler"
	"embyproxy/internal/storage"
	"embyproxy/internal/telegram"
)

func main() {
	if shouldPrintVersion(os.Args[1:]) {
		fmt.Println(buildinfo.String())
		return
	}
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run() error {
	cfg, err := config.Load()
	if err != nil {
		return err
	}
	// Detect the memory envelope before anything allocates: socket buffers, the
	// stream budget, the caches and the log ring all scale from it, and the Go
	// runtime gets a soft heap limit so a busy hour cannot march the heap up to
	// the cgroup ceiling and get the process OOM-killed.
	budget := memlimit.Apply()
	defaultSystemCfg := storage.DefaultSystemConfig()
	log := logging.New(defaultSystemCfg.LogLevel, defaultSystemCfg.LogAccess)
	defer log.Close()
	log.Info("startup", "memory budget resolved", map[string]any{
		"event":       "memoryBudgetResolved",
		"source":      budget.Source,
		"totalMB":     budget.Total >> 20,
		"goHeapMB":    budget.GoHeapLimit >> 20,
		"gogc":        budget.GCPercent,
		"lowProfile":  budget.Low,
		"socketKB":    budget.SocketBufferKB(),
		"streamMB":    budget.StreamBudgetMB(),
		"ttlMapCap":   budget.TTLMapCapacity(),
		"logRing":     budget.LogBufferEntries(),
		"idlePerHost": budget.MaxIdleConnsPerHost(),
	})
	historyEntries, historyFiles := logging.HistoryDefaults()
	if err := log.EnableHistory(filepath.Join(cfg.CWD, "data", "console-logs.jsonl"), historyEntries, historyFiles); err != nil {
		log.Warn("startup", "console log history disabled", map[string]any{"event": "consoleLogHistoryDisabled", "error": err.Error()})
	}
	logBuildInfo(log)
	if cfg.Admin2FADisabled {
		log.Warn("security", "administrator 2FA emergency mode enabled", map[string]any{"event": "admin2FAEmergencyModeEnabled"})
	}
	if errText := auth.ValidateAdminToken(cfg.AdminToken); errText != "" {
		log.Error("startup", "admin token config invalid", map[string]any{"event": "adminTokenConfigInvalid", "error": errText})
		return fmt.Errorf("admin token config invalid: %s", errText)
	}
	store, err := storage.New(cfg.DBPath)
	if err != nil {
		log.Error("startup", "database init failed", map[string]any{"event": "databaseInitFailed", "error": err.Error()})
		return fmt.Errorf("database init failed: %w", err)
	}
	defer store.Close()
	applyRuntimeConfig(context.Background(), store, log)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	ids := identity.NewManager(store)
	if err := ids.Init(ctx); err != nil {
		log.Error("startup", "identity init failed", map[string]any{"event": "identityInitFailed", "error": err.Error()})
		return fmt.Errorf("identity init failed: %w", err)
	}

	tg := telegram.New(store, log)
	checker := auth.NewChecker(cfg, store)
	proxyHandler := proxy.New(cfg, store, ids, log)
	adminHandler := admin.New(cfg, store, checker, tg, log, proxyHandler.ResetNodeRoutingState, proxyHandler)

	keepaliveRunner := keepalive.NewWithIdentity(store, log, ids)
	keepaliveRunner.Start(ctx)
	adminHandler.SetKeepaliveRunner(keepaliveRunner)
	// The report's account half is read from the upstreams themselves, so the
	// daily/weekly/monthly digest can say what was actually played.
	tg.SetSummaryProvider(keepaliveRunner)

	scheduler.New(log, tg, proxyHandler.CleanupTTLMaps).Start(ctx)
	// Keep each node's active upstream connection warm in every proxy pool so
	// playback start does not pay a cold TCP + TLS handshake first.
	proxyHandler.StartUpstreamConnectionWarmer(ctx)

	mux := http.NewServeMux()
	registerRoutes(mux, healthzHandler(cfg), adminHandler, proxyHandler)

	var handler http.Handler = mux
	handler = capture.New(cfg, store, log).Middleware(handler)
	handler = requestMiddleware(log, store, handler)

	// No WriteTimeout on purpose: media streams legitimately run for hours. The
	// read side still needs bounds so a half-open client cannot pin a goroutine
	// forever, and MaxHeaderBytes keeps an abusive header from allocating big.
	server := &http.Server{
		Addr:    cfg.Addr(),
		Handler: handler,
		// Tie every connection/request context to the application lifetime so
		// long-lived handlers such as the admin SSE log stream are cancelled on
		// SIGTERM and cannot stall graceful shutdown for ten seconds.
		BaseContext:       func(net.Listener) context.Context { return ctx },
		ReadHeaderTimeout: 20 * time.Second,
		IdleTimeout:       2 * time.Minute,
		MaxHeaderBytes:    1 << 20,
	}
	serverErr := make(chan error, 1)
	go func() {
		listener, err := net.Listen("tcp", cfg.Addr())
		if err != nil {
			log.Error("startup", "server failed", map[string]any{"event": "serverFailed", "error": err.Error()})
			serverErr <- fmt.Errorf("server listen failed: %w", err)
			return
		}
		listener = nettune.TuneListener(listener)
		logSocketBufferPlan(log)
		log.Info("startup", "server listening", map[string]any{"event": "serverListening", "addr": cfg.Addr(), "db": cfg.DBPath})
		logIdentityProfiles(log, ids)
		if err := server.Serve(listener); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Error("startup", "server failed", map[string]any{"event": "serverFailed", "error": err.Error()})
			serverErr <- fmt.Errorf("server failed: %w", err)
		}
	}()

	var fatalErr error
	select {
	case <-ctx.Done():
	case fatalErr = <-serverErr:
		// Serve/listen failed while the signal context is still alive: cancel
		// background work and continue through the same graceful shutdown path.
		stop()
	}
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := server.Shutdown(shutdownCtx); err != nil {
		log.Error("shutdown", "server shutdown failed", map[string]any{"event": "serverShutdownFailed", "error": err.Error()})
		if fatalErr == nil {
			fatalErr = err
		}
	}
	keepaliveRunner.Wait()
	proxyHandler.Shutdown()
	if fatalErr != nil {
		return fatalErr
	}
	return nil
}

func registerRoutes(mux *http.ServeMux, healthz http.Handler, adminHandler http.Handler, proxyHandler http.Handler) {
	mux.Handle("/healthz", healthz)
	mux.Handle("/admin", adminHandler)
	mux.Handle("/admin/", adminHandler)
	mux.HandleFunc("/favicon.ico", func(w http.ResponseWriter, r *http.Request) {
		capture.SetMeta(r, map[string]any{"mode": "admin", "stage": "favicon"})
		requestlog.SetDebugFinished(r.Context())
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/" {
			capture.SetMeta(r, map[string]any{"mode": "admin", "stage": "admin-redirect"})
			http.Redirect(w, r, "/admin", http.StatusFound)
			return
		}
		proxyHandler.ServeHTTP(w, r)
	})
}

// healthzHandler serves the container health probe: a 3-byte body and no
// database or upstream access. It keeps the deployment check the old /admin
// probe performed — a running process whose ADMIN_TOKEN is missing or still
// the default must report unhealthy — without transferring the 286KB admin
// page every 30 seconds.
func healthzHandler(cfg config.Config) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		// Container probes run every 30s forever; keep them out of the access
		// log/history instead of filling the console ring with ok 200 lines.
		requestlog.SuppressAccessLog(r.Context())
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			w.Header().Set("Allow", "GET, HEAD")
			http.Error(w, "Method Not Allowed", http.StatusMethodNotAllowed)
			return
		}
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		w.Header().Set("Cache-Control", "no-store")
		if errText := auth.ValidateAdminToken(cfg.AdminToken); errText != "" {
			w.WriteHeader(http.StatusInternalServerError)
			if r.Method != http.MethodHead {
				_, _ = io.WriteString(w, "unhealthy\n")
			}
			return
		}
		w.WriteHeader(http.StatusOK)
		if r.Method != http.MethodHead {
			_, _ = io.WriteString(w, "ok\n")
		}
	}
}

func logBuildInfo(log *logging.Logger) {
	info := buildinfo.Current()
	log.Info("startup", "EmbyProxy starting", map[string]any{"event": "serviceStarting", "version": info.Version, "commit": info.Commit, "builtAt": info.BuiltAt})
}

func shouldPrintVersion(args []string) bool {
	if len(args) != 1 {
		return false
	}
	switch args[0] {
	case "version", "--version", "-v":
		return true
	default:
		return false
	}
}

func logIdentityProfiles(log *logging.Logger, ids *identity.Manager) {
	for _, profile := range identity.ProfileKeys() {
		// Device IDs are derived per source device, so only the profile is logged.
		// An empty device name is also derived per source device.
		snap := ids.Resolve(profile, "")
		log.Debug("startup", "upstream identity profile", map[string]any{
			"event":     "identityProfileLoaded",
			"profile":   snap.Profile,
			"label":     snap.Label,
			"client":    snap.ClientName,
			"version":   snap.ClientVersion,
			"device":    snap.DeviceName,
			"userAgent": snap.UserAgent,
		})
	}
}

// logSocketBufferPlan reports both the size we asked for and the size the OS
// will actually honour. Linux silently truncates SO_RCVBUF to net.core.rmem_max
// (208 KiB out of the box), and the truncated value is the reason a container
// can look correctly configured yet never fill its link -- so the clamped case
// is logged as a warning with the exact sysctl commands that lift it.
//
// The effective size is measured on a throwaway socket rather than read from
// /proc, because a container's netns frequently hides net.core.* (Docker
// Desktop / WSL2): there /proc reports nothing and the only honest source is
// what setsockopt/getsockopt returns.
func logSocketBufferPlan(log *logging.Logger) {
	effective := nettune.BufferSize()
	wanted := nettune.RequestedSize()
	readMax, writeMax := nettune.KernelLimits()
	limitKnown := nettune.KernelLimitsVisible()
	effectiveKnown := nettune.EffectiveKnown()
	fields := map[string]any{
		"event":            "socketBufferTuned",
		"requested":        wanted,
		"effective":        effective,
		"effectiveKnown":   effectiveKnown,
		"kernelReadMax":    readMax,
		"kernelWriteMax":   writeMax,
		"kernelLimitsRead": limitKnown,
		"tcpWindowMax":     nettune.TCPWindowMax(),
		"goRuntime":        runtime.GOOS,
	}
	// clamped 由实测值决定，不看 /proc：容器里 net.core.* 常常不可见，Advice()
	// 会因此凭空给出命令，而实际上内核可能已经完整接受了请求。
	clamped := effective < wanted
	if !effectiveKnown {
		fields["event"] = "socketBufferUnverified"
		fields["clamped"] = clamped
		if clamped {
			if advice := nettune.Advice(wanted); len(advice) > 0 {
				fields["advice"] = advice
			}
		}
		log.Warn("startup", "socket buffer size could not be verified; the reported size is the request", fields)
		return
	}
	if clamped {
		fields["clamped"] = true
		advice := nettune.Advice(wanted)
		if len(advice) == 0 {
			// /proc is readable and claims a high enough ceiling while the socket
			// probe disagrees -- trust the probe and still tell the operator.
			advice = []string{"sysctl -w net.core.rmem_max=" + strconv.Itoa(wanted) + " net.core.wmem_max=" + strconv.Itoa(wanted)}
		}
		fields["advice"] = advice
		if !limitKnown {
			fields["adviceHint"] = "net.core.* 在容器 netns 内不可见（Docker Desktop / WSL2）；请在运行引擎的 VM 里执行上面的 sysctl（wsl -d docker-desktop sysctl -w ...），不要写进 compose 的 sysctls。"
		}
		log.Warn("startup", "socket buffer clamped by kernel", fields)
		return
	}
	fields["clamped"] = false
	if !limitKnown {
		fields["note"] = "容器 netns 内看不到 net.core.*；effective 是在临时 socket 上 setsockopt/getsockopt 实测的结果，已完整接受请求值。"
	}
	log.Info("startup", "socket buffers tuned", fields)
}

func applyRuntimeConfig(ctx context.Context, store *storage.Store, log *logging.Logger) {
	systemCfg, err := store.GetSystemConfig(ctx, storage.DefaultSystemConfig())
	if err != nil {
		log.Warn("startup", "system config lookup failed", map[string]any{"event": "systemConfigLookupFailed", "error": err.Error()})
		return
	}
	log.Configure(systemCfg.LogLevel, systemCfg.LogAccess)
	_, envBuffer := nettune.EnvOverrideKB()
	if envBuffer {
		// The operator explicitly set PROXY_SOCKET_BUFFER_KB; it has priority
		// over the saved/default database value applied at startup.
		log.Info("startup", "socket buffer configured from environment", map[string]any{
			"event": "socketBufferFromEnv", "requested": nettune.RequestedSize(), "appliedKB": nettune.RequestedSize() >> 10,
		})
		return
	}
	nettune.SetBufferKB(systemCfg.SocketBufferKB)
	// The saved value is usually written by an earlier install with different
	// hardware, so a 32 MiB setting can outlive the box that could afford it.
	// The budget caps it; say so instead of silently serving with different
	// numbers than the admin panel shows.
	if applied := nettune.RequestedSize() >> 10; applied != systemCfg.SocketBufferKB {
		log.Warn("startup", "socket buffer clamped by memory budget", map[string]any{
			"event":      "socketBufferBudgetClamped",
			"configured": systemCfg.SocketBufferKB,
			"appliedKB":  applied,
			"memoryMB":   memlimit.Current().Total >> 20,
			"hint":       "调低系统设置里的 socket buffer，或给机器更多内存",
		})
	}
}

type statusWriter struct {
	http.ResponseWriter
	status int
	bytes  int64
}

func (w *statusWriter) WriteHeader(status int) {
	w.status = status
	w.ResponseWriter.WriteHeader(status)
}

func (w *statusWriter) Write(chunk []byte) (int, error) {
	if w.status == 0 {
		w.status = http.StatusOK
	}
	n, err := w.ResponseWriter.Write(chunk)
	w.bytes += int64(n)
	return n, err
}

func (w *statusWriter) Flush() {
	_ = w.FlushError()
}

func (w *statusWriter) FlushError() error {
	return http.NewResponseController(w.ResponseWriter).Flush()
}

func (w *statusWriter) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	h, ok := w.ResponseWriter.(http.Hijacker)
	if !ok {
		return nil, nil, http.ErrNotSupported
	}
	return h.Hijack()
}

// Unwrap exposes the wrapped writer so http.ResponseController can reach the
// real connection (deadlines, full-duplex hints) through this middleware.
func (w *statusWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

func requestMiddleware(log *logging.Logger, store *storage.Store, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		id := log.NextRequestID("")
		ctx := context.WithValue(r.Context(), "requestID", id)
		ctx = proxy.WithAccessLogFields(ctx)
		ctx = requestlog.WithAccessLogState(ctx)
		trustProxy := trustsProxy(ctx, store)
		clientIP := auth.ClientIP(r, trustProxy)
		sw := &statusWriter{ResponseWriter: w, status: http.StatusOK}
		started := time.Now()
		req := r.WithContext(ctx)
		next.ServeHTTP(sw, req)
		if log.AccessEnabled() && !requestlog.AccessLogSuppressed(ctx) {
			proxy.LogRequestStarted(ctx, log, req, clientIP, "")
			totalMs := time.Since(started).Milliseconds()
			meta := map[string]any{"id": id, "status": sw.status, "bytes": sw.bytes, "totalMs": totalMs, "ip": clientIP}
			for key, value := range proxy.AccessLogFields(ctx) {
				meta[key] = value
			}
			if bodyStarted, ok := proxy.AccessLogResponseBodyStart(ctx); ok {
				bodyMs := time.Since(bodyStarted).Milliseconds()
				if bodyMs < 0 {
					bodyMs = 0
				}
				if bodyMs > totalMs {
					bodyMs = totalMs
				}
				meta["bodyMs"] = bodyMs
			}
			requestURI := logging.RedactURL(r.URL.RequestURI())
			if uri, ok := requestlog.RequestURI(ctx); ok {
				requestURI = uri
			}
			meta["event"] = "requestFinished"
			meta["method"] = r.Method
			meta["uri"] = requestURI
			if requestlog.DebugFinished(ctx) {
				if log.Enabled("debug") {
					log.Debug("access", "request finished", meta)
				}
			} else {
				logRequestFinished(log, sw.status, meta)
			}
		}
	})
}

func logRequestFinished(log *logging.Logger, status int, meta map[string]any) {
	switch {
	case status >= http.StatusInternalServerError:
		log.Error("access", "request finished", meta)
	case status >= http.StatusBadRequest:
		log.Warn("access", "request finished", meta)
	default:
		log.Info("access", "request finished", meta)
	}
}

func trustsProxy(ctx context.Context, store *storage.Store) bool {
	cfg := storage.DefaultSystemConfig()
	if store == nil {
		return cfg.TrustProxy
	}
	saved, err := store.GetSystemConfig(ctx, cfg)
	if err != nil {
		return cfg.TrustProxy
	}
	return saved.TrustProxy
}
