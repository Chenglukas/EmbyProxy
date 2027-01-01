package proxy

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"os"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"time"

	"embyproxy/internal/auth"
	"embyproxy/internal/capture"
	"embyproxy/internal/config"
	"embyproxy/internal/identity"
	"embyproxy/internal/logging"
	"embyproxy/internal/memlimit"
	"embyproxy/internal/nettune"
	"embyproxy/internal/requestlog"
	"embyproxy/internal/storage"
)

type Handler struct {
	cfg                       config.Config
	store                     *storage.Store
	ids                       *identity.Manager
	log                       *logging.Logger
	lineBan                   *ttlMap
	progressThrottle          *ttlMap
	playbackDedup             *ttlMap
	imageLimiterMu            sync.Mutex
	imageLimiter              *imageRequestLimiter
	imageCacheMu              sync.Mutex
	imageCache                *imageDiskCache
	imagePrefetchSem          chan struct{}
	imageWidth                imageWidthTracker
	streamProbes              *streamProbeCache
	progressAsyncSem          chan struct{}
	progressAsyncWG           sync.WaitGroup
	progressQueueMu           sync.Mutex
	progressQueues            map[string]*progressSession
	retryWarmWG               sync.WaitGroup
	swr                       *apiSWRCache
	swrRefreshWG              sync.WaitGroup
	hotCache                  *hotCache
	activeMu                  sync.Mutex
	activeTarget              map[string]string
	noRedirectClient          *http.Client
	defaultFollowClient       *http.Client
	playbackActionClient      *http.Client
	playbackStreamClient      *http.Client
	playbackStreamProbeClient *http.Client
	imageFollowClient         *http.Client
	rawDirectClient           *http.Client
	rawLinkKeyMu              sync.Mutex
	rawLinkKey                []byte
	targetAttemptTimeout      time.Duration
	lifecycleMu               sync.Mutex
	lifecycleCtx              context.Context
	lifecycleCancel           context.CancelFunc
	prefetchWG                sync.WaitGroup
}

const (
	accessLogFieldUpstreamPool = "upstreamPool"

	upstreamPoolNoRedirect          = "noRedirect"
	upstreamPoolDefaultFollow       = "defaultFollow"
	upstreamPoolPlaybackAction      = "playbackAction"
	upstreamPoolPlaybackStream      = "playbackStream"
	upstreamPoolPlaybackStreamProbe = "playbackStreamProbe"
	upstreamPoolImageFollow         = "imageFollow"
	upstreamPoolRawDirect           = "rawDirect"
	upstreamPoolUndefined           = "undefined"
)

// UpstreamTargetAttemptTimeout limits how long one upstream may take to
// produce a usable response before failover moves to the next target.
const UpstreamTargetAttemptTimeout = 15 * time.Second

var errUpstreamTargetAttemptTimeout = errors.New("upstream target attempt timeout")

type targetAttemptTimerContextKey struct{}

type targetAttemptTimer struct {
	mu      sync.Mutex
	started bool
	timer   *time.Timer
	timeout time.Duration
	cancel  context.CancelCauseFunc
}

func (t *targetAttemptTimer) start() {
	if t == nil {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.started {
		return
	}
	t.started = true
	t.timer = time.AfterFunc(t.timeout, func() {
		t.cancel(errUpstreamTargetAttemptTimeout)
	})
}

func (t *targetAttemptTimer) stop() bool {
	if t == nil {
		return true
	}
	t.mu.Lock()
	started := t.started
	timer := t.timer
	t.mu.Unlock()
	return !started || timer.Stop()
}

func startTargetAttemptTimer(ctx context.Context) {
	timer, _ := ctx.Value(targetAttemptTimerContextKey{}).(*targetAttemptTimer)
	timer.start()
}

type parsedRoute struct {
	URL      *url.URL
	Segments []string
	Name     string
	Secret   string
	Path     string
	HasKey   bool
}

const (
	rawHostLookupTimeout = 3 * time.Second
	playbackStateTimeout = time.Second
	// bodyCopyBufferSize is the maximum/default chunk size shared by the media
	// paths (splice uses it as its drain window). Pipelined copies size their
	// geometry to the response length at runtime: small known-length bodies
	// shrink down to 64 KiB, while unknown-length and large streams keep the
	// 1 MiB x 3 maximum — measured on loopback, that geometry lifted a single
	// stream from 0.42 to ~2.0 GiB/s.
	bodyCopyBufferSize = streamBufferSize
)

// proxyConnIdleTimeout bounds how long an upstream socket may sit without a
// single byte before it is torn down. It is the last line of defence for an
// abandoned stream: when a player skips or seeks, its reader goroutine can be
// parked inside Read() while holding a stream geometry (2–3 MiB of buffers).
// Two minutes was the old value and it is far too generous for the target
// deployment — a few skips in a row could pin tens of megabytes for minutes on a
// 1 GiB box. Twenty seconds is longer than any healthy origin pause and short
// enough that the memory comes back on its own.
var proxyConnIdleTimeout = upstreamIdleTimeoutDefault()

func upstreamIdleTimeoutDefault() time.Duration {
	const (
		fallback = 30 * time.Second
		minValue = 5 * time.Second
		maxValue = 10 * time.Minute
	)
	raw := strings.TrimSpace(os.Getenv("PROXY_UPSTREAM_IDLE_SEC"))
	if raw == "" {
		return fallback
	}
	secs, err := strconv.Atoi(raw)
	if err != nil || secs <= 0 {
		return fallback
	}
	d := time.Duration(secs) * time.Second
	if d < minValue {
		return minValue
	}
	if d > maxValue {
		return maxValue
	}
	return d
}

// debugCopyProfile enables per-request read/write blocking accounting so the
// copy hot path can be profiled without a debugger.
var debugCopyProfile = os.Getenv("PROXY_DEBUG_COPY") != ""
var debugDrainUpstream = os.Getenv("PROXY_DRAIN_UPSTREAM") != ""
var debugSynthWrite = os.Getenv("PROXY_SYNTH_WRITE") != ""

// writeSynthBody writes the same volume the upstream would have produced, without
// touching the upstream body, so the client-facing write path can be measured
// in isolation.
func writeSynthBody(w http.ResponseWriter, log *logging.Logger) {
	started := time.Now()
	const total = int64(512 << 20)
	buf := getStreamBuffer()
	defer putStreamBuffer(buf)
	writer := &bodyCopyWriter{writer: w}
	var written int64
	for written < total {
		n, err := writer.Write(buf)
		written += int64(n)
		if err != nil {
			break
		}
	}
	if debugCopyProfile {
		log.Info("copy", "synthetic write profile", map[string]any{
			"event":   "copyProfileSynth",
			"bytes":   written,
			"writeMs": writer.blocked.Milliseconds(),
			"wallMs":  time.Since(started).Milliseconds(),
			"bufSize": streamBufferSize,
		})
	}
}

func New(cfg config.Config, store *storage.Store, ids *identity.Manager, log *logging.Logger) *Handler {
	defaults := storage.DefaultSystemConfig()
	var imageLimiter *imageRequestLimiter
	if defaults.ImageProxyLimitEnabled {
		imageLimiter = newImageRequestLimiter(defaults.ImageProxyMaxConcurrent, time.Duration(defaults.ImageProxyRequestIntervalMS)*time.Millisecond)
	}
	playbackActionTransport := newProxyTransport(false)
	playbackStreamTransport := newProxyTransport(false)
	// The redirect policies differ per API family, but the underlying sockets do
	// not: sharing one standard transport lets an API call warm the connection
	// that the next image/API request reuses, and collapses three idle pools
	// into one on small boxes.
	standardTransport := newProxyTransport(false)
	lifecycleCtx, lifecycleCancel := context.WithCancel(context.Background())
	return &Handler{
		cfg:                       cfg,
		store:                     store,
		ids:                       ids,
		log:                       log,
		lineBan:                   newTTLMap(),
		progressThrottle:          newTTLMap(),
		playbackDedup:             newTTLMap(),
		imageLimiter:              imageLimiter,
		imageCache:                newImageCacheFromSystemConfig(cfg, defaults),
		imagePrefetchSem:          make(chan struct{}, imagePrefetchConcurrency),
		streamProbes:              newStreamProbeCache(),
		progressAsyncSem:          make(chan struct{}, progressAsyncConcurrency),
		progressQueues:            map[string]*progressSession{},
		swr:                       newAPISWRCacheFromEnv(),
		hotCache:                  newHotCache(),
		activeTarget:              map[string]string{},
		noRedirectClient:          newProxyHTTPClientWithTransport(false, standardTransport),
		defaultFollowClient:       newProxyHTTPClientWithTransport(true, standardTransport),
		playbackActionClient:      newProxyHTTPClientWithTransport(true, playbackActionTransport),
		playbackStreamClient:      newProxyHTTPClientWithTransport(true, playbackStreamTransport),
		playbackStreamProbeClient: newProxyHTTPClientWithTransport(false, playbackStreamTransport),
		imageFollowClient:         newProxyHTTPClientWithTransport(true, standardTransport),
		rawDirectClient:           newRawHTTPClient(),
		rawLinkKey:                newRawLinkKey(cfg.AdminToken),
		lifecycleCtx:              lifecycleCtx,
		lifecycleCancel:           lifecycleCancel,
	}
}

// Shutdown cancels background poster prefetches and waits for them to exit.
// Call after the HTTP server has stopped accepting requests.
func (h *Handler) Shutdown() {
	if h == nil {
		return
	}
	h.lifecycleMu.Lock()
	cancel := h.lifecycleCancel
	h.lifecycleMu.Unlock()
	if cancel != nil {
		cancel()
	}
	h.prefetchWG.Wait()
}

func newProxyHTTPClient(follow bool) *http.Client {
	return newProxyHTTPClientWithTransport(follow, newProxyTransport(false))
}

func newProxyHTTPClientWithTransport(follow bool, transport http.RoundTripper) *http.Client {
	if transport == nil {
		transport = newProxyTransport(false)
	}
	client := &http.Client{Transport: transport, CheckRedirect: checkProxyRedirect}
	if !follow {
		client.CheckRedirect = func(req *http.Request, via []*http.Request) error {
			return http.ErrUseLastResponse
		}
	}
	return client
}

// checkProxyRedirect keeps the first request's Referer on every followed
// redirect. net/http would otherwise send the previous hop URL, including
// tokens such as api_key, which native clients never do. A custom
// CheckRedirect replaces the default policy, so the 10-redirect limit is kept
// here as well.
func checkProxyRedirect(req *http.Request, via []*http.Request) error {
	if len(via) >= 10 {
		return errors.New("stopped after 10 redirects")
	}
	if ref := via[0].Header.Get("Referer"); ref != "" {
		req.Header.Set("Referer", ref)
	} else {
		req.Header.Del("Referer")
	}
	return nil
}

func newRawHTTPClient() *http.Client {
	return &http.Client{Transport: newProxyTransport(true)}
}

// upstreamReadBufferSize is the bufio.Reader the transport gives every upstream
// connection. The zero-copy path in splice.go depends on it: a body read that asks
// for at least this many bytes goes straight to the socket and leaves nothing parked
// in that buffer, which is what keeps the body offset equal to the socket offset.
// Raising it without raising spliceDrainSize breaks that handoff.
const upstreamReadBufferSize = 64 << 10

// upstreamWriteBufferSize keeps request writes in one syscall for the small bodies
// (auth, manifest, image) that dominate request count.
const upstreamWriteBufferSize = 64 << 10

func newProxyTransport(protectRaw bool) *http.Transport {
	dialer := &net.Dialer{
		Timeout:   15 * time.Second,
		KeepAlive: 30 * time.Second,
	}
	budget := memlimit.Current()
	// Idle upstream connections are cheap in CPU and expensive in memory: each
	// one pins a read buffer, a write buffer and a pair of kernel socket
	// buffers. Every transport still keeps its own idle pool (plain API/image
	// share the standard one, playback and raw direct stay separate), so the
	// per-host cap scales with the memory budget instead of using a fixed
	// large-machine value, while keeping enough warm connections for a burst
	// of channel zapping.
	transport := &http.Transport{
		Proxy:                 http.ProxyFromEnvironment,
		DialContext:           dialWithIdleTimeout(dialer, proxyConnIdleTimeout),
		DisableCompression:    true,
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          budget.MaxIdleConns(),
		MaxIdleConnsPerHost:   budget.MaxIdleConnsPerHost(),
		MaxConnsPerHost:       0,
		IdleConnTimeout:       90 * time.Second,
		ReadBufferSize:        upstreamReadBufferSize,
		WriteBufferSize:       upstreamWriteBufferSize,
		TLSHandshakeTimeout:   15 * time.Second,
		ResponseHeaderTimeout: UpstreamTargetAttemptTimeout,
		ExpectContinueTimeout: 5 * time.Second,
		// Go's client keeps no TLS sessions unless told to. Upstream links sit
		// across the ocean, so every reconnect after an idle timeout or a
		// dropped socket otherwise pays a full certificate handshake again.
		// A shared LRU cache resumes those sessions (TLS 1.3 PSK / 1.2
		// tickets) and saves both RTTs and RSA/ECDSA work on the proxy box.
		TLSClientConfig: &tls.Config{ClientSessionCache: tls.NewLRUClientSessionCache(64)},
	}
	if protectRaw {
		transport.Proxy = nil
		transport.DialContext = dialPublicOnlyWithIdleTimeout(dialer, proxyConnIdleTimeout)
	}
	return transport
}

func dialWithIdleTimeout(dialer *net.Dialer, timeout time.Duration) func(context.Context, string, string) (net.Conn, error) {
	return func(ctx context.Context, network, addr string) (net.Conn, error) {
		conn, err := dialer.DialContext(ctx, network, addr)
		if err != nil {
			return nil, err
		}
		return wrapUpstreamConn(conn, timeout), nil
	}
}

// tuneUpstreamTCP is a variable only so tests can observe that both upstream
// dial paths pass every connection through the same tuning step.
var tuneUpstreamTCP = nettune.TuneTCP

// wrapUpstreamConn applies the shared upstream socket policy: enlarge the TCP
// buffers to the value the memory budget and kernel accept, then (unless
// explicitly disabled) put the per-read idle deadline around it.
//
// Both dialWithIdleTimeout and dialPublicOnlyWithIdleTimeout must finish here.
// Raw-direct cloud links bypass the normal dialer and previously returned here
// untuned, leaving that playback path at the OS default socket buffers while
// every other upstream connection got the bandwidth-delay-product sizing.
func wrapUpstreamConn(conn net.Conn, timeout time.Duration) net.Conn {
	if conn == nil {
		return nil
	}
	tuneUpstreamTCP(conn, nettune.BufferSize())
	if os.Getenv("PROXY_NO_IDLE_DEADLINE") != "" {
		return conn
	}
	return &idleTimeoutConn{Conn: conn, timeout: timeout}
}

type idleTimeoutConn struct {
	net.Conn
	timeout time.Duration
}

func (c *idleTimeoutConn) Read(p []byte) (int, error) {
	_ = c.Conn.SetReadDeadline(time.Now().Add(c.timeout))
	return c.Conn.Read(p)
}

func (c *idleTimeoutConn) Write(p []byte) (int, error) {
	_ = c.Conn.SetWriteDeadline(time.Now().Add(c.timeout))
	return c.Conn.Write(p)
}

func dialPublicOnlyWithIdleTimeout(dialer *net.Dialer, timeout time.Duration) func(context.Context, string, string) (net.Conn, error) {
	return func(ctx context.Context, network, addr string) (net.Conn, error) {
		host, port, err := net.SplitHostPort(addr)
		if err != nil {
			return nil, err
		}
		ips, err := resolvePublicDialIPs(ctx, host)
		if err != nil {
			return nil, err
		}
		var lastErr error
		for _, ip := range ips {
			conn, err := dialer.DialContext(ctx, network, net.JoinHostPort(ip.String(), port))
			if err == nil {
				return wrapUpstreamConn(conn, timeout), nil
			}
			lastErr = err
		}
		if lastErr != nil {
			return nil, lastErr
		}
		return nil, fmt.Errorf("no public dial address for %s", host)
	}
}

func resolvePublicDialIPs(ctx context.Context, host string) ([]net.IP, error) {
	if ip := net.ParseIP(host); ip != nil {
		if rawIPBlocked(ip) {
			return nil, fmt.Errorf("blocked private raw host: %s", host)
		}
		return []net.IP{ip}, nil
	}
	lookupCtx, cancel := context.WithTimeout(ctx, rawHostLookupTimeout)
	defer cancel()
	ips, err := net.DefaultResolver.LookupIP(lookupCtx, "ip", host)
	if err != nil {
		return nil, err
	}
	out := make([]net.IP, 0, len(ips))
	for _, ip := range ips {
		if rawIPBlocked(ip) {
			continue
		}
		out = append(out, ip)
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("blocked private raw host: %s", host)
	}
	return out, nil
}

func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	ctx := withPlaybackLogState(r.Context())
	r = r.WithContext(ctx)
	capture.SetMeta(r, map[string]any{"mode": "proxy", "stage": "route-parse"})
	parsed, status, message := h.parseRequest(r)
	if status != 0 {
		capture.SetMeta(r, map[string]any{"stage": routeStage(status, message)})
		http.Error(w, message, status)
		return
	}
	capture.SetMeta(r, map[string]any{"node": parsed.Name, "stage": "node-lookup"})
	node, err := h.store.GetNode(ctx, "admin", parsed.Name)
	if err != nil {
		h.log.Error("proxy", "node lookup failed", map[string]any{"event": "nodeLookupFailed", "node": parsed.Name, "error": err.Error()})
		http.Error(w, "Node lookup failed", http.StatusInternalServerError)
		return
	}
	if node == nil {
		capture.SetMeta(r, map[string]any{"node": parsed.Name, "stage": "node-not-found"})
		http.Error(w, "Node not found", http.StatusNotFound)
		return
	}
	capture.SetMeta(r, map[string]any{"node": parsed.Name, "impersonated": node.Impersonate})
	requestlog.SetRequestURI(ctx, logging.RedactProxyURL(r.URL.RequestURI(), parsed.Name, node.Secret))
	LogRequestStarted(ctx, h.log, r, auth.ClientIP(r, h.trustsProxy(ctx)), parsed.Name)
	parsed.Secret = node.Secret
	strip := 1
	if node.Secret != "" {
		if len(parsed.Segments) < 2 || parsed.Segments[1] != node.Secret {
			capture.SetMeta(r, map[string]any{"node": parsed.Name, "secret": node.Secret, "stage": "invalid-secret"})
			h.log.Warn("proxy", "invalid node secret", map[string]any{"event": "invalidNodeSecret", "node": parsed.Name, "ip": auth.ClientIP(r, h.trustsProxy(ctx))})
			http.Error(w, "Node not found", http.StatusNotFound)
			return
		}
		strip = 2
		parsed.HasKey = true
	}
	parsed.Path = buildRemainingPath(parsed.URL, parsed.Segments, strip)
	capture.SetMeta(r, map[string]any{"node": parsed.Name, "secret": node.Secret, "stage": "route-ready"})
	if parsed.Path == "/" && !strings.HasSuffix(r.URL.Path, "/") {
		capture.SetMeta(r, map[string]any{"node": parsed.Name, "secret": node.Secret, "stage": "trailing-slash-redirect"})
		redirect := *r.URL
		redirect.Path += "/"
		http.Redirect(w, r, redirect.String(), http.StatusMovedPermanently)
		return
	}
	env := h.proxyEnv(ctx)
	if r.Method == http.MethodOptions {
		capture.SetMeta(r, map[string]any{"node": parsed.Name, "secret": node.Secret, "stage": "cors-preflight"})
		sendCORSPreflight(w, r.Header.Get("Origin"), env)
		return
	}
	if strings.EqualFold(r.Header.Get("Upgrade"), "websocket") {
		h.handleWebSocket(w, r, *node, parsed)
		return
	}
	body, err := h.requestBodyForReplay(w, r)
	if err != nil {
		if errors.Is(err, capture.ErrRequestBodyTooLarge) {
			http.Error(w, "Request body too large", http.StatusRequestEntityTooLarge)
			return
		}
		http.Error(w, "Request body error", http.StatusBadRequest)
		return
	}
	res, err := h.handleNode(ctx, r, *node, parsed, body, env)
	if err != nil {
		if errors.Is(err, identity.ErrInvalidQueryEncoding) {
			capture.SetMeta(r, map[string]any{"stage": "invalid-query-encoding"})
			http.Error(w, "Invalid query encoding", http.StatusBadRequest)
			return
		}
		failFields := map[string]any{
			"event": "requestFailed", "id": requestID(r, h.log), "node": parsed.Name,
			"method": r.Method, "error": err.Error(),
		}
		if uri, ok := requestlog.RequestURI(ctx); ok {
			failFields["uri"] = uri
		}
		h.log.Error("proxy", "request failed", withAccessLogFields(ctx, failFields))
		http.Error(w, "Bad Gateway", http.StatusBadGateway)
		return
	}
	h.sendResponse(w, r, res)
}

func (h *Handler) CleanupTTLMaps() {
	h.hotCache.cleanup(time.Now())
	h.lineBan.Cleanup()
	h.progressThrottle.Cleanup()
	h.playbackDedup.Cleanup()
	if imageCache := h.ensureImageCache(context.Background()); imageCache != nil {
		imageCache.CleanupExpired()
	}
	if h.store != nil {
		h.store.CleanupNodeCache()
		reportDays := 1
		if tgCfg, err := h.store.GetTGConfig(context.Background()); err == nil {
			reportDays = tgCfg.ReportDaysOrDefault()
		}
		_ = h.store.PrunePlayBuckets(context.Background(), storage.PlayBucketKeepDays(reportDays))
		_ = h.store.PrunePlaybackStates(context.Background(), 24*time.Hour)
	}
}

func (h *Handler) ResetNodeRoutingState(uid, name string) {
	key := strings.TrimSpace(uid + ":" + strings.ToLower(name))
	if key == ":" {
		return
	}
	h.activeMu.Lock()
	delete(h.activeTarget, key)
	h.activeMu.Unlock()
	h.lineBan.DeletePrefix(key + "|")
}

func (h *Handler) parseRequest(r *http.Request) (parsedRoute, int, string) {
	segments := []string{}
	trimmed := strings.Trim(r.URL.Path, "/")
	if trimmed != "" {
		for _, part := range strings.Split(trimmed, "/") {
			decoded, err := url.PathUnescape(part)
			if err != nil {
				return parsedRoute{}, http.StatusBadRequest, "Bad Request: invalid URL encoding"
			}
			segments = append(segments, decoded)
		}
	}
	name := strings.ToLower(strings.TrimSpace(firstSegment(segments)))
	if name == "" {
		return parsedRoute{}, http.StatusBadRequest, "Missing node name"
	}
	if !nodeNameRE.MatchString(name) {
		return parsedRoute{}, http.StatusNotFound, "Node not found"
	}
	return parsedRoute{URL: r.URL, Segments: segments, Name: name}, 0, ""
}

func (h *Handler) handleNode(ctx context.Context, r *http.Request, node storage.Node, parsed parsedRoute, body []byte, env config.ProxyEnv) (*http.Response, error) {
	ctx = withUpstreamTrace(ctx)
	targets := storage.SplitTargets(node.Target)
	requestID := requestID(r, h.log)
	nodeName := parsed.Name
	capture.SetMeta(r, map[string]any{"mode": "proxy", "node": nodeName, "secret": node.Secret, "stage": "proxy-handle"})
	if len(targets) == 0 {
		capture.SetMeta(r, map[string]any{"mode": "proxy", "node": nodeName, "secret": node.Secret, "stage": "no-targets"})
		return textResponse(http.StatusInternalServerError, "Invalid node target", nil), nil
	}
	nodeKey := "admin:" + nodeName
	expectedActive, ordered := h.targetOrder(nodeKey, targets)
	var lastRes *http.Response
	var lastErr error
	var lastAttemptMS int64
	tried := 0
	for _, target := range ordered {
		banKey := nodeKey + "|" + target
		if _, banned := h.lineBan.Get(banKey); banned && len(targets) > 1 {
			continue
		}
		tried++
		started := time.Now()
		nodeTry := node
		nodeTry.Target = target
		capture.ClearErrorMeta(r)
		res, err := h.runTargetWithRetry(ctx, r, nodeTry, parsed, body, env)
		if err != nil {
			if errors.Is(err, identity.ErrInvalidQueryEncoding) {
				h.closeBody(lastRes)
				return nil, err
			}
			if ctx.Err() != nil {
				h.closeBody(lastRes)
				return nil, ctx.Err()
			}
			h.lineBan.Set(banKey, 1, time.Minute)
			attemptMS := time.Since(started).Milliseconds()
			capture.AppendErrorAttempt(r, "target-attempt", err, map[string]any{"target": logging.RedactURL(target), "targetAttemptMs": attemptMS})
			h.log.Warn("proxy", "target failed", withAccessLogFields(ctx, map[string]any{"event": "targetFailed", "id": requestID, "node": nodeName, "target": logging.FormatTarget(target), "targetAttemptMs": attemptMS, "error": err.Error()}))
			lastErr = err
			lastAttemptMS = attemptMS
			h.setLastResponse(&lastRes, textResponse(http.StatusBadGateway, "Bad Gateway", nil))
			continue
		}
		status := res.StatusCode
		if status < 500 && status != http.StatusForbidden && status != http.StatusNotFound && status != http.StatusRequestedRangeNotSatisfiable {
			h.closeBody(lastRes)
			lastRes = nil
			capture.ClearErrorMeta(r)
			h.markTargetHealthy(nodeKey, targets, target, expectedActive)
			responseReadyMs := time.Since(started).Milliseconds()
			SetAccessLogField(ctx, "responseReadyMs", responseReadyMs)
			MarkAccessLogResponseBodyStart(ctx, time.Now())
			logFields := responseReadyLogFields(ctx, res, map[string]any{"event": "upstreamReady", "id": requestID, "node": nodeName, "target": logging.FormatTarget(target), "status": status, "responseReadyMs": responseReadyMs})
			h.logResponseReady("proxy", status, logFields)
			setAccessLogTargetFields(ctx, logFields)
			return res, nil
		}
		h.lineBan.Set(banKey, 1, time.Minute)
		attemptMS := time.Since(started).Milliseconds()
		capture.AppendRetryableStatusAttempt(r, "target-attempt", status, attemptMS, logging.RedactURL(target))
		h.log.Warn("proxy", "target returned retryable status", retryableStatusLogFields(res, withAccessLogFields(ctx, map[string]any{"event": "upstreamRetryableStatus", "id": requestID, "node": nodeName, "target": logging.FormatTarget(target), "status": status, "targetAttemptMs": attemptMS})))
		lastErr = nil
		lastAttemptMS = attemptMS
		h.setLastResponse(&lastRes, res)
	}
	if tried == 0 {
		for _, target := range ordered {
			started := time.Now()
			nodeTry := node
			nodeTry.Target = target
			capture.ClearErrorMeta(r)
			res, err := h.runTargetWithRetry(ctx, r, nodeTry, parsed, body, env)
			if err != nil {
				if errors.Is(err, identity.ErrInvalidQueryEncoding) {
					h.closeBody(lastRes)
					return nil, err
				}
				if ctx.Err() != nil {
					h.closeBody(lastRes)
					return nil, ctx.Err()
				}
				attemptMS := time.Since(started).Milliseconds()
				lastErr = err
				lastAttemptMS = attemptMS
				capture.AppendErrorAttempt(r, "target-attempt", err, map[string]any{"target": logging.RedactURL(target), "targetAttemptMs": attemptMS})
				h.setLastResponse(&lastRes, textResponse(http.StatusBadGateway, "Bad Gateway", nil))
				continue
			}
			status := res.StatusCode
			if status < 500 && status != http.StatusForbidden && status != http.StatusNotFound && status != http.StatusRequestedRangeNotSatisfiable {
				h.closeBody(lastRes)
				lastRes = nil
				capture.ClearErrorMeta(r)
				h.markTargetHealthy(nodeKey, targets, target, expectedActive)
				return res, nil
			}
			attemptMS := time.Since(started).Milliseconds()
			lastErr = nil
			lastAttemptMS = attemptMS
			capture.AppendRetryableStatusAttempt(r, "target-attempt", status, attemptMS, logging.RedactURL(target))
			h.setLastResponse(&lastRes, res)
		}
	}
	if lastRes != nil {
		if lastErr != nil {
			capture.SetErrorMeta(r, "target-attempt", lastErr, map[string]any{"meta": map[string]any{"targetAttemptMs": lastAttemptMS}})
		} else if status := lastRes.StatusCode; status >= 500 || status == http.StatusForbidden || status == http.StatusNotFound || status == http.StatusRequestedRangeNotSatisfiable {
			capture.SetRetryableStatusMeta(r, "target-attempt", status, lastAttemptMS)
		}
		return lastRes, nil
	}
	if lastErr != nil {
		capture.SetErrorMeta(r, "target-attempt", lastErr, map[string]any{"meta": map[string]any{"targetAttemptMs": lastAttemptMS}})
		return nil, lastErr
	}
	return textResponse(http.StatusBadGateway, "Bad Gateway", nil), nil
}

type cancelOnCloseBody struct {
	io.ReadCloser
	cancel context.CancelCauseFunc
}

func (b *cancelOnCloseBody) Close() error {
	err := b.ReadCloser.Close()
	b.cancel(nil)
	return err
}

func (h *Handler) targetTimeout() time.Duration {
	if h != nil && h.targetAttemptTimeout > 0 {
		return h.targetAttemptTimeout
	}
	return UpstreamTargetAttemptTimeout
}

func (h *Handler) runTargetAttempt(ctx context.Context, fetch func(context.Context) (*http.Response, error)) (*http.Response, error) {
	attemptCtx, cancel := context.WithCancelCause(ctx)
	timer := &targetAttemptTimer{timeout: h.targetTimeout(), cancel: cancel}
	attemptCtx = context.WithValue(attemptCtx, targetAttemptTimerContextKey{}, timer)

	res, err := fetch(attemptCtx)
	if err != nil {
		timer.stop()
		cause := context.Cause(attemptCtx)
		cancel(err)
		if errors.Is(cause, errUpstreamTargetAttemptTimeout) {
			return res, errUpstreamTargetAttemptTimeout
		}
		return res, err
	}
	if !timer.stop() {
		h.closeBody(res)
		cancel(errUpstreamTargetAttemptTimeout)
		return nil, errUpstreamTargetAttemptTimeout
	}
	if res == nil || res.Body == nil {
		cancel(nil)
		return res, nil
	}
	if source := streamResumeSource(res); source != "" && res.Request != nil {
		client := upstreamClientForResponse(res)
		// Keep the recorded upstream connection across the context swap, or the
		// zero-copy path loses track of the socket it needs to splice from.
		swapped := ctx
		if holder := upstreamConnHolderFromContext(res.Request.Context()); holder != nil {
			swapped = context.WithValue(ctx, upstreamConnKey{}, holder)
		}
		res.Request = res.Request.WithContext(swapped)
		attachUpstreamClient(res, client)
		markStreamResumeCandidate(res, source)
	}
	res.Body = &cancelOnCloseBody{ReadCloser: res.Body, cancel: cancel}
	return res, nil
}

func setRequestClientLogFields(ctx context.Context, r *http.Request) {
	if ctx == nil || r == nil {
		return
	}
	if ua := strings.TrimSpace(r.Header.Get("User-Agent")); ua != "" {
		SetAccessLogField(ctx, "clientUA", ua)
	}
	if client := strings.TrimSpace(r.Header.Get("X-Emby-Client")); client != "" {
		SetAccessLogField(ctx, "clientName", client)
	}
	if version := strings.TrimSpace(r.Header.Get("X-Emby-Client-Version")); version != "" {
		SetAccessLogField(ctx, "clientVersion", version)
	}
}

func (h *Handler) handleOneTarget(ctx context.Context, r *http.Request, node storage.Node, parsed parsedRoute, body []byte, env config.ProxyEnv) (response *http.Response, err error) {
	base, err := url.Parse(node.Target)
	if err != nil {
		return nil, err
	}
	if node.DirectPlay == storage.DirectPlaySmart {
		node.DirectExternal = false
	}
	// Resolve before raw-link sanitization or any outbound rewriting. Invalid
	// source queries must not disappear during routing and bypass validation.
	snap, err := requestIdentity(h.ids, r, node)
	if err != nil {
		return nil, err
	}
	isCapy := isCapyClient(r)
	clientIP := auth.ClientIP(r, h.trustsProxy(ctx))
	reqOrigin := r.Header.Get("Origin")
	forwardPath := parsed.Path
	basePath := strings.TrimRight(base.Path, "/")
	if embyPathRE.MatchString(forwardPath) && embyPathRE.MatchString(basePath) {
		forwardPath = embyPrefixRE.ReplaceAllString(forwardPath, "")
		if forwardPath == "" {
			forwardPath = "/"
		}
	}
	if env.CapyStripEmby == "1" && isCapy && embyPathRE.MatchString(forwardPath) {
		forwardPath = embyPrefixRE.ReplaceAllString(forwardPath, "")
		if forwardPath == "" {
			forwardPath = "/"
		}
	}
	if forwardPath == directPlayLinkPath || strings.HasPrefix(forwardPath, directPlayLinkPath+"/") {
		token := strings.TrimPrefix(forwardPath, directPlayLinkPath+"/")
		SetAccessLogField(ctx, "requestKind", "direct-play-link")
		setRequestClientLogFields(ctx, r)
		return h.handleDirectPlaySignedLink(ctx, r, node, parsed, token, env, reqOrigin)
	}
	// Clients that resolve server-relative paths against an Emby base URL that
	// ends in "/emby" (for example /node/emby) turn an old "/__raw__" link into
	// "/node/emby/__raw__". Accept that extra "/emby" segment as an alias so
	// already issued links keep working instead of being forwarded upstream.
	rawPath := forwardPath
	if embyPathRE.MatchString(rawPath) {
		rawPath = embyPrefixRE.ReplaceAllString(rawPath, "")
		if rawPath == "" {
			rawPath = "/"
		}
	}
	cloudLink := rawPath == cloudLinkPath
	if cloudLink || rawPath == "/__raw__" || strings.HasPrefix(rawPath, "/__raw__/") {
		scope := routePrefix(parsed.Name, node.Secret)
		if cloudLink {
			scope += cloudLinkPath
		}
		raw, rawLinkTrusted := h.signedRawURLFromQuery(r, scope)
		if raw == "" && strings.HasPrefix(rawPath, "/__raw__/") {
			raw = strings.TrimPrefix(rawPath, "/__raw__/")
		}
		u, err := url.Parse(raw)
		if cloudLink {
			if !rawLinkTrusted || err != nil || !cloud115Target(u) || (r.Method != http.MethodGet && r.Method != http.MethodHead) {
				return textResponse(http.StatusGone, "Invalid or expired media link", nil), nil
			}
			if node.DirectPlay == storage.DirectPlaySmart {
				return h.cloudRedirect(ctx, r, node, u, env, "media-source"), nil
			}
			// Reused PlaybackInfo after switching back to proxy follows the raw path.
		}
		if err != nil || u.Scheme == "" || u.Host == "" {
			capture.SetMeta(r, map[string]any{"mode": "proxy", "node": parsed.Name, "secret": node.Secret, "stage": "raw-bad-url"})
			return textResponse(http.StatusBadRequest, "Bad raw url", nil), nil
		}
		if u.Scheme != "http" && u.Scheme != "https" {
			capture.SetMeta(r, map[string]any{"mode": "proxy", "node": parsed.Name, "secret": node.Secret, "stage": "raw-bad-protocol"})
			return textResponse(http.StatusBadRequest, "Bad Request", nil), nil
		}
		if !h.rawHostAllowedFor(ctx, node, u, env, rawLinkTrusted) {
			capture.SetMeta(r, map[string]any{"mode": "proxy", "node": parsed.Name, "secret": node.Secret, "stage": "raw-forbidden", "targetUrl": u.String()})
			return localForbiddenResponse("raw", u.String()), nil
		}
		rawRequest := requestWithoutRawLinkSignature(r)
		capture.SetMeta(r, map[string]any{"mode": "direct", "node": parsed.Name, "secret": node.Secret, "stage": "raw-direct", "targetUrl": u.String()})
		SetAccessLogField(ctx, "requestKind", "raw-direct")
		setRequestClientLogFields(ctx, r)
		out, err := h.handleRawDirect(ctx, rawRequest, raw, env, node, body, rawLinkTrusted)
		if err == nil && out != nil && rawLinkTrusted && (cloudLink || isDirectStreamingMedia(r, u, out.Header, out.StatusCode)) {
			h.registerPlayback(r, storage.PlaybackInput{
				Node: node, RequestIP: clientIP, Headers: r.Header, Status: out.StatusCode, RespHeader: out.Header,
				IsPlayback: true, Mode: "proxy", Route: streamRoute(out, u), RequestURL: r.URL.Path,
				Method: r.Method, OccurredAt: playbackRequestOccurredAt(r.Context()),
			})
		}
		return out, err
	}
	targetURL := resolveTargetURL(base, forwardPath, r.URL.RawQuery)
	if h.isSTRM(targetURL.Path) && !strmStreamPathRE.MatchString(targetURL.Path) {
		SetAccessLogField(ctx, "requestKind", "strm")
		setRequestClientLogFields(ctx, r)
		return h.handleSTRM(ctx, r, node, parsed, targetURL, body, env)
	}
	p := strings.ToLower(targetURL.Path)
	isStreaming := streamingRE.MatchString(forwardPath)
	isStatic := (staticExtRE.MatchString(forwardPath) || embyImagesRE.MatchString(forwardPath)) && r.Method == http.MethodGet
	isAuthAPI := authAPIRE.MatchString(p)
	isPlaybackAPI := isPlaybackPath(p)
	isImageAPI := isImagePath(targetURL.Path)
	isAdditionalPartsAPI := isAdditionalPartsPath(targetURL.Path)
	shouldProxyMedia := isPlaybackAPI || isImageAPI || isAdditionalPartsAPI
	requestKind := "api"
	switch {
	case isImageAPI:
		requestKind = "image"
	case isSessionsPlayingProgressPath(targetURL.Path):
		requestKind = "progress"
	case isSessionsPlayingLifecyclePath(targetURL.Path):
		requestKind = "playback-lifecycle"
	case isPlaybackStreamRequest(r, targetURL):
		requestKind = "stream"
	case isAdditionalPartsAPI:
		requestKind = "additionalparts"
	case isPlaybackAPI:
		requestKind = "playback-api"
	case isStreaming:
		requestKind = "streaming"
	case isStatic:
		requestKind = "static"
	}
	SetAccessLogField(ctx, "requestKind", requestKind)
	if isStreaming || isPlaybackAPI || isImageAPI {
		setRequestClientLogFields(ctx, r)
	}
	if node.Impersonate && snap.SourceDeviceID != "" && !isStatic && !isImageAPI && !isPublicSystemInfoPath(parsed.Path) {
		// Learn only explicit identities from successful node requests. Raw
		// and STRM routes have already returned above; inferred stream IDs
		// must never become new source observations.
		defer func() {
			if err == nil && response != nil && response.StatusCode >= 200 && response.StatusCode < 300 {
				h.ids.RememberSourceDevice(parsed.Name, snap.SourceDeviceID)
			}
		}()
	}
	if shouldProxyMedia {
		// A direct play must leave the proxy entirely: answering it with the
		// upstream URL is what lets the client saturate its own link. Anything
		// else stays on the proxy path.
		if isPlaybackAPI {
			if redirected, ok := h.directPlayRedirect(ctx, r, node, parsed, targetURL, env, reqOrigin); ok {
				return redirected, nil
			}
		}
		return h.handleMediaProxy(ctx, r, node, parsed, targetURL, body, env, isPlaybackAPI, isImageAPI, isAdditionalPartsAPI, reqOrigin, clientIP)
	}
	outboundHeaders := cloneHeader(r.Header)
	if isStatic {
		applyIdentityToResourceURL(snap, targetURL, outboundHeaders, node)
	} else {
		applyIdentityToURL(snap, targetURL, outboundHeaders, node)
	}
	capture.SetMeta(r, map[string]any{"mode": "proxy", "node": parsed.Name, "secret": node.Secret, "stage": "proxy-target", "targetUrl": targetURL.String()})
	headers := cloneHeader(outboundHeaders)
	stripProxyMetadataHeaders(headers)
	deleteHeaders(headers, "Content-Length")
	if isCapy && isAuthAPI {
		deleteHeaders(headers, "X-Emby-Token", "X-MediaBrowser-Token", "X-Authorization")
		az := headers.Get("Authorization")
		if bearerOrTokenRE.MatchString(az) {
			headers.Del("Authorization")
		}
		if headers.Get("Content-Type") == "" {
			headers.Set("Content-Type", "application/json;charset=utf-8")
		}
	}
	headers.Set("Host", base.Host)
	applyIdentity(snap, headers, node)
	if isAuthAPI {
		// Logins mirror a native client: source Accept, Content-Type and
		// X-Requested-With pass through, and no Origin/Referer is sent.
		deleteHeaders(headers, "Origin", "Referer")
	}
	setProxyUA(snap, headers, node)
	if isStatic {
		headers.Del("Range")
	}
	if isEmosNode(node, targetURL, env) {
		applyEmosHeaders(headers, env)
	}
	if node.Impersonate && isPublicSystemInfoPath(parsed.Path) {
		if err := identity.NormalizeImpersonatedResource(targetURL, headers, snap, identity.ResourcePublicInfo); err != nil {
			return nil, err
		}
	}
	capture.SetMeta(r, map[string]any{"mode": "proxy", "node": parsed.Name, "secret": node.Secret, "stage": "proxy-prepared", "targetUrl": targetURL.String(), "outboundHeaders": headers})
	capture.SetMeta(r, map[string]any{"mode": "proxy", "node": parsed.Name, "secret": node.Secret, "stage": "general-proxy", "targetUrl": targetURL.String(), "outboundHeaders": headers})
	if h.swr != nil && h.swr.eligible(r, targetURL.Path) {
		return h.serveGeneralSWR(ctx, r, node, parsed, targetURL, base, headers, env, reqOrigin)
	}
	res, err := h.doFetch(ctx, h.noRedirectClient, targetURL, r.Method, headers, body)
	if err != nil {
		return nil, err
	}
	// A 403 is returned as-is; retries are left to the client.
	out, err := h.finishGeneralResponse(ctx, r, res, node, parsed, targetURL, base, headers, env, reqOrigin, isStatic, isImageAPI, isStreaming)
	if err != nil {
		return nil, err
	}
	if h.swr != nil && r.Method != http.MethodGet && r.Method != http.MethodHead && out.StatusCode >= 200 && out.StatusCode < 300 {
		// Invalidate only after the upstream confirmed the mutation. Invalidating
		// before the write commits lets a concurrent GET cache pre-mutation data
		// under the new epoch, which would then survive for the full TTL.
		h.maybeInvalidateSWRForMutation(r, parsed.Name, targetURL.Path)
	}
	return h.maybePrefetchImages(ctx, r, node, parsed, targetURL, headers, out)
}

func (h *Handler) requestBodyForReplay(w http.ResponseWriter, r *http.Request) ([]byte, error) {
	if r.Method == http.MethodGet || r.Method == http.MethodHead || r.Body == nil {
		return nil, nil
	}
	if w != nil {
		// ReadHeaderTimeout only bounds the headers. Without a deadline on the
		// body, a client can send headers within 20s and then trickle the body
		// forever, pinning a handler goroutine and up to MaxRetryBodyBytes.
		rc := http.NewResponseController(w)
		_ = rc.SetReadDeadline(time.Now().Add(30 * time.Second))
		defer func() { _ = rc.SetReadDeadline(time.Time{}) }()
	}
	return capture.DrainAndRemember(r, h.cfg.Defaults.MaxRetryBodyBytes)
}

func (h *Handler) registerPlayback(r *http.Request, in storage.PlaybackInput) {
	if r != nil && in.Route != "" {
		SetAccessLogField(r.Context(), "playbackRoute", in.Route)
	}
	if h == nil || h.store == nil {
		return
	}
	if !in.IsPlayback {
		return
	}
	if in.OccurredAt <= 0 {
		in.OccurredAt = time.Now().UnixMilli()
	}
	if r != nil {
		_ = registerPlaybackLog(r.Context(), in)
	}
	h.logPlayback(in)
}

func (h *Handler) finishPlaybackLog(r *http.Request, inboundBytes, outboundBytes int64) {
	if h == nil || h.store == nil || r == nil {
		return
	}
	if in, ok := takePlaybackTrafficLog(r.Context(), inboundBytes, outboundBytes); ok {
		h.logPlayback(in)
	}
}

func (h *Handler) recordPlaybackState(ctx context.Context, in storage.PlaybackInput) {
	if h == nil || h.store == nil {
		return
	}
	if in.OccurredAt <= 0 {
		in.OccurredAt = time.Now().UnixMilli()
	}
	if ctx == nil {
		ctx = context.Background()
	}
	writeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), playbackStateTimeout)
	defer cancel()
	if err := h.store.LogPlayback(writeCtx, in); err != nil {
		if h.log != nil {
			h.log.Warn("playback", "playback state write failed", map[string]any{"event": "playbackStateWriteFailed", "error": err.Error()})
		}
		return
	}
}

func (h *Handler) logPlayback(in storage.PlaybackInput) {
	if h == nil || h.store == nil {
		return
	}
	if in.OccurredAt <= 0 {
		in.OccurredAt = time.Now().UnixMilli()
	}
	ok := h.store.LogPlaybackAsync(in)
	if !ok && h.log != nil {
		h.log.Warn("playback", "playback stat queue full", map[string]any{"event": "playbackStatDropped", "stateOnly": in.PlaybackStateOnly})
	}
}

func (h *Handler) sendResponse(w http.ResponseWriter, r *http.Request, res *http.Response) {
	if res == nil {
		http.Error(w, "No response", http.StatusBadGateway)
		return
	}
	defer res.Body.Close()
	resumePlan, canResume := h.streamResumePlan(r, res)
	// 纯 TCP 两侧、长度已知、无 Range 续传时，"上游socket -> 管道 -> 客户端socket"
	// 全程在内核里完成，省掉两次用户态拷贝。
	if stats, ok := h.trySpliceResponse(w, r, res, canResume); ok {
		h.finishPlaybackLog(r, stats.readBytes, stats.writeBytes)
		return
	}
	copyResponseHeaders(w.Header(), res.Header, res.Uncompressed)
	if canResume {
		w.Header().Set("Content-Length", fmt.Sprintf("%d", resumePlan.responseLength()))
	}
	if isPlaybackBody(r, res) {
		// Ask a fronting nginx to forward chunks instead of buffering them.
		w.Header().Set("X-Accel-Buffering", "no")
	}
	w.WriteHeader(res.StatusCode)
	if debugDrainUpstream {
		_, _ = io.Copy(io.Discard, res.Body)
		return
	}
	if debugSynthWrite {
		writeSynthBody(w, h.log)
		return
	}
	stats := bodyCopyStats{}
	var copyErr error
	if res.Body != nil && r.Method != http.MethodHead {
		if canResume {
			stats, copyErr = h.copyResponseBodyWithResume(w, r, res, resumePlan)
		} else {
			stats, copyErr = h.copyResponseBody(w, r, res)
		}
	}
	h.finishPlaybackLog(r, stats.readBytes-hotReadBytes(res.Body), stats.writeBytes)
	// A normal return would send the final chunk, turning a broken origin
	// stream into a successful EOF. Headers are already committed.
	if copyErr != nil && isPlaybackBody(r, res) && w.Header().Get("Content-Length") == "" &&
		r.Context().Err() == nil && r.Context().Value(http.ServerContextKey) != nil {
		panic(http.ErrAbortHandler)
	}
}

type bodyCopyStats struct {
	readBytes  int64
	writeBytes int64
}

func isPlaybackBody(r *http.Request, res *http.Response) bool {
	return r != nil && r.Method == http.MethodGet && res != nil &&
		(res.StatusCode == http.StatusOK || res.StatusCode == http.StatusPartialContent) &&
		streamResumeSource(res) != "" && streamResumeResponseLooksLikeMedia(res)
}

func newBodyCopyWriter(w http.ResponseWriter, r *http.Request, res *http.Response) *bodyCopyWriter {
	out := &bodyCopyWriter{writer: w}
	if isPlaybackBody(r, res) {
		out.flush = http.NewResponseController(w).Flush
	}
	return out
}

func (h *Handler) copyResponseBody(w http.ResponseWriter, r *http.Request, res *http.Response) (bodyCopyStats, error) {
	started := time.Now()
	reader := &bodyCopyReader{reader: res.Body, started: started, abort: streamAbortFunc(res)}
	writer := newBodyCopyWriter(w, r, res)
	if r != nil {
		if abort := reader.abort; abort != nil {
			// A player that closes its socket cancels the inbound request context,
			// and context.AfterFunc turns that into a teardown of the upstream
			// request — no goroutine until it actually fires.
			stopWatch := context.AfterFunc(r.Context(), abort)
			defer stopWatch()
		}
	}
	hint := responseContentLength(res)
	copied, readErr, writeErr := copyStreamPipelinedHint(writer, reader, hint)
	// io.EOF is how a body normally ends; only a real transport failure is an
	// error here.
	if errors.Is(readErr, io.EOF) {
		readErr = nil
	}
	err := writeErr
	if err == nil {
		err = readErr
	}
	stats := bodyCopyStats{readBytes: reader.bytes, writeBytes: writer.bytes}
	SetAccessLogField(requestContext(r), "streamCopyMode", "copy")
	setBodyCopySummaryFields(r, reader, writer, started, copied)
	if debugCopyProfile {
		h.log.Info("copy", "copy profile", map[string]any{
			"event":   "copyProfile",
			"uri":     r.URL.Path,
			"bytes":   reader.bytes,
			"calls":   reader.calls,
			"readMs":  reader.blocked.Milliseconds(),
			"writeMs": writer.blocked.Milliseconds(),
			"wallMs":  time.Since(started).Milliseconds(),
			"bufSize": streamBufferSize,
		})
	}
	setBodyCopyFirstReadAccessLogFields(requestContext(r), reader, false)
	setPlaybackWaitFields(r, res, reader, writer)
	if ctxErr := requestContextErr(r); err != nil || ctxErr != nil {
		h.logBodyCopyIssue(r, res, copied, err, ctxErr, time.Since(started), reader, writer)
	}
	return stats, err
}

// firstReadMs may be near zero even when playback runs out of data just
// after a successful probe. Track individual blocking calls, not time spent
// waiting for a pipeline buffer. Reuse the timestamps collected for stats.
const playbackStartupWindow = 4 << 20

func setPlaybackWaitFields(r *http.Request, res *http.Response, reader *bodyCopyReader, writer *bodyCopyWriter) {
	const slow = 250 * time.Millisecond
	if (reader.startupWait < slow && writer.startupWait < slow) || !isPlaybackBody(r, res) {
		return
	}
	if reader.startupWait >= slow {
		SetAccessLogField(r.Context(), "startupReadWaitMs", reader.startupWait.Milliseconds())
		SetAccessLogField(r.Context(), "startupReadAfterBytes", reader.startupOffset)
	}
	if writer.startupWait >= slow {
		SetAccessLogField(r.Context(), "startupWriteWaitMs", writer.startupWait.Milliseconds())
	}
}

// setBodyCopySummaryFields makes transfer speed diagnosable from the access
// log even on a successful stream: total copy time and throughput, plus how
// much of the time was spent waiting for upstream bytes versus waiting for the
// downstream socket to accept writes. Max/slow-call counters separate a single
// long stall from continuous slowness.
func setBodyCopySummaryFields(r *http.Request, reader *bodyCopyReader, writer *bodyCopyWriter, started time.Time, copied int64) {
	if r == nil {
		return
	}
	ctx := r.Context()
	elapsed := time.Since(started)
	if elapsed < 0 {
		elapsed = 0
	}
	SetAccessLogField(ctx, "copyMs", elapsed.Milliseconds())
	if elapsed > 0 && copied > 0 {
		SetAccessLogField(ctx, "throughputBps", copied*int64(time.Second)/int64(elapsed))
	}
	if reader != nil {
		if reader.bytes > 0 {
			SetAccessLogField(ctx, "upstreamReadBytes", reader.bytes)
		}
		if reader.calls > 0 {
			SetAccessLogField(ctx, "copyReadCalls", reader.calls)
		}
		if reader.blocked > 0 {
			SetAccessLogField(ctx, "upstreamReadWaitMs", reader.blocked.Milliseconds())
			SetAccessLogField(ctx, "upstreamReadMaxMs", reader.maxDuration.Milliseconds())
		}
		if reader.slowCalls > 0 {
			SetAccessLogField(ctx, "upstreamReadSlowCalls", reader.slowCalls)
		}
	}
	if writer != nil {
		if writer.bytes > 0 {
			SetAccessLogField(ctx, "downstreamWriteBytes", writer.bytes)
		}
		if writer.calls > 0 {
			SetAccessLogField(ctx, "copyWriteCalls", writer.calls)
		}
		if writer.blocked > 0 {
			SetAccessLogField(ctx, "downstreamWriteWaitMs", writer.blocked.Milliseconds())
			SetAccessLogField(ctx, "downstreamWriteMaxMs", writer.maxDuration.Milliseconds())
		}
		if writer.slowCalls > 0 {
			SetAccessLogField(ctx, "downstreamWriteSlowCalls", writer.slowCalls)
		}
	}
}

type bodyCopyReader struct {
	startupWait   time.Duration
	startupOffset int64
	reader        io.Reader
	started       time.Time
	bytes         int64
	calls         int64
	blocked       time.Duration
	lastDuration  time.Duration
	maxDuration   time.Duration
	slowCalls     int64
	lastErr       error
	lastAt        time.Time
	firstReadAt   time.Time
	firstReadMs   int64
	// abort tears down the upstream request. It is called when the client side
	// of the copy has failed: the reader goroutine is parked inside
	// res.Body.Read, and without cancelling that request it would hold its
	// 3 MiB of pooled buffers (and its budget reservation) until the upstream
	// either sends more data or trips the 2 minute idle deadline. On a small box
	// that turns a burst of client aborts into a memory stall.
	abort func()
}

func (r *bodyCopyReader) abortRead() {
	if r != nil && r.abort != nil {
		r.abort()
	}
}

func (r *bodyCopyReader) Read(p []byte) (int, error) {
	started := time.Now()
	n, err := r.reader.Read(p)
	finished := time.Now()
	r.blocked += finished.Sub(started)
	r.calls++
	r.lastDuration = finished.Sub(started)
	if r.lastDuration > r.maxDuration {
		r.maxDuration = r.lastDuration
	}
	if r.lastDuration >= 250*time.Millisecond {
		r.slowCalls++
	}
	r.lastAt = finished
	if r.bytes < playbackStartupWindow && r.lastDuration > r.startupWait && (n > 0 || errors.Is(err, os.ErrDeadlineExceeded)) {
		r.startupWait, r.startupOffset = r.lastDuration, r.bytes
	}
	if n > 0 {
		if r.bytes == 0 {
			r.firstReadAt = finished
			if !r.started.IsZero() {
				r.firstReadMs = finished.Sub(r.started).Milliseconds()
				if r.firstReadMs < 0 {
					r.firstReadMs = 0
				}
			}
		}
		r.bytes += int64(n)
	}
	if err != nil && err != io.EOF {
		r.lastErr = err
	}
	return n, err
}

type bodyCopyWriter struct {
	writer       io.Writer
	flush        func() error
	startupWait  time.Duration
	bytes        int64
	calls        int64
	blocked      time.Duration
	lastDuration time.Duration
	maxDuration  time.Duration
	slowCalls    int64
	lastErr      error
	lastAt       time.Time
	shortWrite   bool
}

func (w *bodyCopyWriter) Write(p []byte) (int, error) {
	started := time.Now()
	n, err := w.writer.Write(p)
	if w.flush != nil && err == nil && n > 0 && n == len(p) {
		// Flush every write. Media bytes are timing-sensitive: a delayed or
		// coalesced flush adds latency, and when the first write is large the
		// remaining bytes would sit in the server buffer until the timer fires
		// or the next Write arrives — which can be seconds away on a stalled
		// or sparse stream.
		if flushErr := w.flush(); errors.Is(flushErr, http.ErrNotSupported) {
			w.flush = nil
		} else {
			err = flushErr
		}
	}
	finished := time.Now()
	w.calls++
	w.blocked += finished.Sub(started)
	w.lastDuration = finished.Sub(started)
	if w.lastDuration > w.maxDuration {
		w.maxDuration = w.lastDuration
	}
	if w.lastDuration >= 250*time.Millisecond {
		w.slowCalls++
	}
	w.lastAt = finished
	if n > 0 {
		if w.bytes < playbackStartupWindow && w.lastDuration > w.startupWait {
			w.startupWait = w.lastDuration
		}
		w.bytes += int64(n)
	}
	if err != nil {
		w.lastErr = err
	}
	if err == nil && n != len(p) {
		w.shortWrite = true
	}
	return n, err
}

func requestContextErr(r *http.Request) error {
	if r == nil {
		return nil
	}
	return r.Context().Err()
}

func requestContext(r *http.Request) context.Context {
	if r == nil {
		return nil
	}
	return r.Context()
}

func (h *Handler) logBodyCopyIssue(r *http.Request, res *http.Response, copied int64, copyErr, ctxErr error, elapsed time.Duration, reader *bodyCopyReader, writer *bodyCopyWriter) {
	if h == nil || h.log == nil {
		return
	}
	side := bodyCopyIssueSide(copyErr, ctxErr, reader, writer)
	reason := side
	if ctxErr != nil {
		reason = "client-context-canceled"
	}
	meta := map[string]any{
		"event":        "bodyCopyInterrupted",
		"status":       res.StatusCode,
		"side":         side,
		"reason":       reason,
		"copiedBytes":  copied,
		"readBytes":    reader.bytes,
		"writeBytes":   writer.bytes,
		"readCalls":    reader.calls,
		"writeCalls":   writer.calls,
		"copyMs":       elapsed.Milliseconds(),
		"lastReadMs":   reader.lastDuration.Milliseconds(),
		"lastWriteMs":  writer.lastDuration.Milliseconds(),
		"target":       responseLogTarget(res),
		"contentRange": strings.TrimSpace(res.Header.Get("Content-Range")),
		"contentLen":   strings.TrimSpace(res.Header.Get("Content-Length")),
	}
	setBodyCopyFirstReadLogFields(meta, reader)
	if r != nil {
		meta["id"] = requestID(r, h.log)
		meta["method"] = r.Method
		if uri := responseCopyRequestURI(r); uri != "" {
			meta["uri"] = uri
		}
		if rg := strings.TrimSpace(r.Header.Get("Range")); rg != "" {
			meta["range"] = rg
		}
	}
	var reqCtx context.Context
	if r != nil {
		reqCtx = r.Context()
	}
	if copyErr != nil {
		meta["error"] = copyErr.Error()
		setBodyCopyAccessLogField(reqCtx, "bodyCopyError", copyErr.Error())
	}
	if ctxErr != nil {
		meta["contextErr"] = ctxErr.Error()
		setBodyCopyAccessLogField(reqCtx, "bodyCopyContextErr", ctxErr.Error())
	}
	addStreamResumeLogFields(reqCtx, meta)
	setBodyCopyFirstReadAccessLogFields(reqCtx, reader, true)
	setBodyCopyAccessLogField(reqCtx, "bodyCopySide", side)
	if reqCtx != nil {
		meta = withAccessLogFields(reqCtx, meta)
	}
	h.log.Warn("proxy", "response body copy interrupted", meta)
}

func responseCopyRequestURI(r *http.Request) string {
	if r == nil {
		return ""
	}
	if uri, ok := requestlog.RequestURI(r.Context()); ok {
		return uri
	}
	return ""
}

func setBodyCopyAccessLogField(ctx context.Context, key string, value any) {
	if ctx == nil {
		return
	}
	SetAccessLogField(ctx, key, value)
}

func setBodyCopyFirstReadLogFields(meta map[string]any, reader *bodyCopyReader) {
	if meta == nil || reader == nil {
		return
	}
	if !reader.firstReadAt.IsZero() {
		meta["firstReadMs"] = reader.firstReadMs
		return
	}
	meta["firstReadStatus"] = "none"
}

func setBodyCopyFirstReadAccessLogFields(ctx context.Context, reader *bodyCopyReader, includeMissing bool) {
	if ctx == nil || reader == nil {
		return
	}
	if !reader.firstReadAt.IsZero() {
		SetAccessLogField(ctx, "firstReadMs", reader.firstReadMs)
		return
	}
	if includeMissing {
		SetAccessLogField(ctx, "firstReadStatus", "none")
	}
}

func bodyCopyIssueSide(copyErr, ctxErr error, reader *bodyCopyReader, writer *bodyCopyWriter) string {
	if writer.lastErr != nil || writer.shortWrite || errors.Is(copyErr, io.ErrShortWrite) {
		return "downstream-write"
	}
	if ctxErr != nil {
		return "context"
	}
	if reader.lastErr != nil {
		return "upstream-read"
	}
	if copyErr != nil {
		return "copy"
	}
	return "context"
}

func (h *Handler) doFetch(ctx context.Context, client *http.Client, target *url.URL, method string, headers http.Header, body []byte) (*http.Response, error) {
	startTargetAttemptTimer(ctx)
	if pool := h.upstreamPoolName(client); pool != "" {
		SetAccessLogField(ctx, accessLogFieldUpstreamPool, pool)
	}
	// The fetch context is cancelable so the response path can unblock a reader
	// that is parked on an upstream body read after the client went away. The
	// cancel func rides on the resulting request's context, so no extra
	// plumbing is needed downstream.
	ctx, cancel := context.WithCancel(ctx)
	ctx = context.WithValue(ctx, streamAbortContextKey{}, cancel)
	attemptStart := time.Now()
	ctx, upstreamTrace := ensureUpstreamTrace(ctx)
	upstreamTrace.beginAttempt(ctx)
	ctx = withUpstreamAttemptTrace(ctx, upstreamTrace, attemptStart)
	var reader io.Reader
	if method != http.MethodGet && method != http.MethodHead && body != nil {
		reader = bytes.NewReader(body)
	}
	// 零拷贝直出需要知道上游最终用的是哪条连接（GotConn），因此只在 GET 且
	// 该路径开启时挂 trace；其余请求不为用不上的功能付代价。
	if method == http.MethodGet {
		if traced, ok := withUpstreamConnTrace(ctx); ok {
			ctx = traced
		}
	}
	req, err := http.NewRequestWithContext(ctx, method, target.String(), reader)
	if err != nil {
		cancel()
		return nil, err
	}
	req.Header = cloneHeader(headers)
	// A player may close every probe/seek socket. Keep that decision local
	// to the player; the transport manages its own persistent connections.
	if (method == http.MethodGet || method == http.MethodHead) &&
		(req.Header.Get("Range") != "" || client == h.playbackStreamClient || client == h.playbackStreamProbeClient || streamingRE.MatchString(target.Path)) {
		deleteHeaders(req.Header, "Connection", "Proxy-Connection", "Keep-Alive")
	}
	req.Host = target.Host
	res, err := client.Do(req)
	if err != nil {
		cancel()
		return res, err
	}
	upstreamTrace.recordResponse(ctx, res)
	attachUpstreamClient(res, client)
	return res, nil
}

// streamAbortContextKey carries the cancel func of the upstream fetch.
type streamAbortContextKey struct{}

// streamAbortFunc returns the cancel func that tears down the upstream request
// behind res, or nil when the response did not come from doFetch.
func streamAbortFunc(res *http.Response) func() {
	if res == nil {
		return nil
	}
	// runTargetAttempt rebases Request onto the parent for future retries.
	// The live attempt's cancellation still belongs to the body.
	if body, ok := res.Body.(*cancelOnCloseBody); ok {
		return func() { body.cancel(context.Canceled) }
	}
	if res.Request == nil {
		return nil
	}
	cancel, _ := res.Request.Context().Value(streamAbortContextKey{}).(context.CancelFunc)
	return cancel
}

func (h *Handler) upstreamPoolName(client *http.Client) string {
	if client == nil {
		return ""
	}
	switch client {
	case h.noRedirectClient:
		return upstreamPoolNoRedirect
	case h.defaultFollowClient:
		return upstreamPoolDefaultFollow
	case h.playbackActionClient:
		return upstreamPoolPlaybackAction
	case h.playbackStreamClient:
		return upstreamPoolPlaybackStream
	case h.playbackStreamProbeClient:
		return upstreamPoolPlaybackStreamProbe
	case h.imageFollowClient:
		return upstreamPoolImageFollow
	case h.rawDirectClient:
		return upstreamPoolRawDirect
	}
	// Smart playback changes redirect handling but shares the streaming transport.
	if h.playbackStreamClient != nil && sameRoundTripper(client.Transport, h.playbackStreamClient.Transport) {
		return upstreamPoolPlaybackStream
	}
	if h.rawDirectClient != nil && sameRoundTripper(client.Transport, h.rawDirectClient.Transport) {
		return upstreamPoolRawDirect
	}
	return upstreamPoolUndefined
}

func sameRoundTripper(a, b http.RoundTripper) bool {
	if a == nil || b == nil {
		return false
	}
	av := reflect.ValueOf(a)
	bv := reflect.ValueOf(b)
	if !av.IsValid() || !bv.IsValid() || av.Type() != bv.Type() || !av.Comparable() {
		return false
	}
	return av.Interface() == bv.Interface()
}

func textResponse(status int, body string, headers http.Header) *http.Response {
	if headers == nil {
		headers = http.Header{}
	}
	return &http.Response{StatusCode: status, Status: fmt.Sprintf("%d %s", status, http.StatusText(status)), Header: headers, Body: io.NopCloser(strings.NewReader(body))}
}

func bytesResponse(status int, body []byte, headers http.Header) *http.Response {
	if headers == nil {
		headers = http.Header{}
	}
	return &http.Response{StatusCode: status, Status: fmt.Sprintf("%d %s", status, http.StatusText(status)), Header: headers, Body: io.NopCloser(bytes.NewReader(body))}
}

func buildRemainingPath(u *url.URL, segments []string, strip int) string {
	path := "/"
	if len(segments) > strip {
		path += strings.Join(segments[strip:], "/")
	}
	if strings.HasSuffix(u.Path, "/") && path != "/" {
		path += "/"
	}
	return path
}

func resolveTargetURL(base *url.URL, path, rawQuery string) *url.URL {
	u := *base
	basePath := strings.TrimRight(base.Path, "/")
	if basePath == "" {
		u.Path = path
	} else {
		u.Path = basePath + ensureLeadingSlash(path)
	}
	if rawQuery != "" {
		if u.RawQuery == "" {
			u.RawQuery = rawQuery
			return &u
		}
		q := u.Query()
		incoming, _ := url.ParseQuery(rawQuery)
		for key, values := range incoming {
			q.Del(key)
			for _, value := range values {
				q.Add(key, value)
			}
		}
		u.RawQuery = q.Encode()
	}
	return &u
}

func ensureLeadingSlash(path string) string {
	if strings.HasPrefix(path, "/") {
		return path
	}
	return "/" + path
}

func firstSegment(segments []string) string {
	if len(segments) == 0 {
		return ""
	}
	return segments[0]
}

func routeStage(status int, message string) string {
	if status == http.StatusBadRequest && strings.Contains(message, "encoding") {
		return "bad-encoding"
	}
	if status == http.StatusBadRequest {
		return "missing-name"
	}
	return "invalid-name"
}

func schemeHost(r *http.Request) string {
	scheme := "http"
	if r.TLS != nil {
		scheme = "https"
	}
	if forwarded := r.Header.Get("X-Forwarded-Proto"); forwarded != "" {
		scheme = strings.TrimSpace(strings.Split(forwarded, ",")[0])
	}
	return scheme + "://" + r.Host
}

func requestID(r *http.Request, log *logging.Logger) string {
	if id := r.Context().Value("requestID"); id != nil {
		if s, ok := id.(string); ok && s != "" {
			return s
		}
	}
	return log.NextRequestID("")
}

func (h *Handler) proxyEnv(ctx context.Context) config.ProxyEnv {
	env := h.cfg.ProxyEnv()
	cfg, err := h.store.GetSystemConfig(ctx, h.defaultSystemConfig())
	if err != nil {
		h.log.Warn("proxy", "system config lookup failed", map[string]any{"event": "systemConfigLookupFailed", "error": err.Error()})
		return env
	}
	env.CapyStripEmby = cfg.CapyStripEmby
	env.EmosCompat = cfg.EmosCompat
	env.EmosMatchHosts = cfg.EmosMatchHosts
	env.EmosProxyID = cfg.EmosProxyID
	env.EmosProxyName = cfg.EmosProxyName
	env.CORSAllowOrigin = cfg.CORSAllowOrigin
	env.ExternalAllowHosts = cfg.ExternalAllowHosts
	env.ExternalAllowAny = cfg.ExternalAllowAny
	return env
}

func (h *Handler) trustsProxy(ctx context.Context) bool {
	defaults := h.defaultSystemConfig()
	cfg, err := h.store.GetSystemConfig(ctx, defaults)
	if err != nil {
		h.log.Warn("proxy", "system config lookup failed", map[string]any{"event": "systemConfigLookupFailed", "error": err.Error()})
		return defaults.TrustProxy
	}
	return cfg.TrustProxy
}

func (h *Handler) systemConfig(ctx context.Context) storage.SystemConfig {
	defaults := h.defaultSystemConfig()
	if h.store == nil {
		return defaults
	}
	cfg, err := h.store.GetSystemConfig(ctx, defaults)
	if err != nil {
		if h.log != nil {
			h.log.Warn("proxy", "system config lookup failed", map[string]any{"event": "systemConfigLookupFailed", "error": err.Error()})
		}
		return defaults
	}
	return cfg
}

func (h *Handler) defaultSystemConfig() storage.SystemConfig {
	return storage.DefaultSystemConfig()
}

func (h *Handler) rawHostAllowed(ctx context.Context, node storage.Node, rawURL *url.URL, env config.ProxyEnv) bool {
	return h.rawHostAllowedFor(ctx, node, rawURL, env, false)
}

func (h *Handler) rawHostAllowedFor(ctx context.Context, node storage.Node, rawURL *url.URL, env config.ProxyEnv, bypassExternalAuth bool) bool {
	if rawURL == nil || rawHostBlocked(ctx, rawURL.Hostname()) {
		return false
	}
	if bypassExternalAuth {
		return true
	}
	if env.ExternalAllowAny {
		return true
	}
	targetHost := strings.ToLower(rawURL.Host)
	targetName := strings.ToLower(rawURL.Hostname())
	allowed := map[string]bool{}
	for _, target := range storage.SplitTargets(node.Target) {
		if u, err := url.Parse(target); err == nil && u.Host != "" {
			host := strings.ToLower(u.Host)
			allowed[host] = true
			if name := strings.ToLower(u.Hostname()); name != "" {
				allowed[name] = true
			}
		}
	}
	for _, item := range strings.Split(env.ExternalAllowHosts, ",") {
		if host := strings.TrimSpace(strings.ToLower(item)); host != "" {
			allowed[host] = true
			if name := hostnameOf(host); name != "" {
				allowed[name] = true
			}
		}
	}
	if allowed[targetHost] || allowed[targetName] {
		return true
	}
	// A node's playback endpoint commonly redirects the media to a sibling host
	// of the same site (api.example.com -> cdn.example.com). Exact host matching
	// turns that into "403 Forbidden direct host" on every playback attempt,
	// while the API page keeps working, so widen to the registrable domain only.
	for candidate := range allowed {
		if sameSiteHost(targetName, candidate) {
			return true
		}
	}
	return false
}

func rawHostBlocked(ctx context.Context, host string) bool {
	host = strings.TrimSpace(host)
	if host == "" {
		return true
	}
	if ip := net.ParseIP(host); ip != nil {
		return rawIPBlocked(ip)
	}
	lookupCtx, cancel := context.WithTimeout(ctx, rawHostLookupTimeout)
	defer cancel()
	ips, err := net.DefaultResolver.LookupIP(lookupCtx, "ip", host)
	if err != nil || len(ips) == 0 {
		return true
	}
	for _, ip := range ips {
		if rawIPBlocked(ip) {
			return true
		}
	}
	return false
}

func rawIPBlocked(ip net.IP) bool {
	addr, ok := netIPAddr(ip)
	if !ok || !addr.IsGlobalUnicast() {
		return true
	}
	for _, prefix := range rawBlockedIPPrefixes {
		if prefix.Contains(addr) {
			return true
		}
	}
	return false
}

func netIPAddr(ip net.IP) (netip.Addr, bool) {
	if ip == nil {
		return netip.Addr{}, false
	}
	if v4 := ip.To4(); v4 != nil {
		addr, ok := netip.AddrFromSlice(v4)
		return addr, ok
	}
	v6 := ip.To16()
	if v6 == nil {
		return netip.Addr{}, false
	}
	addr, ok := netip.AddrFromSlice(v6)
	if !ok {
		return netip.Addr{}, false
	}
	return addr.Unmap(), true
}

var rawBlockedIPPrefixes = mustParseRawBlockedIPPrefixes([]string{
	"0.0.0.0/8",
	"10.0.0.0/8",
	"100.64.0.0/10",
	"127.0.0.0/8",
	"169.254.0.0/16",
	"172.16.0.0/12",
	"192.0.0.0/24",
	"192.0.2.0/24",
	"192.31.196.0/24",
	"192.52.193.0/24",
	"192.88.99.0/24",
	"192.168.0.0/16",
	"192.175.48.0/24",
	"198.18.0.0/15",
	"198.51.100.0/24",
	"203.0.113.0/24",
	"224.0.0.0/4",
	"240.0.0.0/4",
	"255.255.255.255/32",
	"::/128",
	"::1/128",
	"::ffff:0:0/96",
	"64:ff9b::/96",
	"64:ff9b:1::/48",
	"100::/64",
	"2001::/23",
	"2001:db8::/32",
	"2002::/16",
	"2620:4f:8000::/48",
	"3fff::/20",
	"5f00::/16",
	"fc00::/7",
	"fe80::/10",
	"fec0::/10",
	"ff00::/8",
})

func mustParseRawBlockedIPPrefixes(values []string) []netip.Prefix {
	out := make([]netip.Prefix, 0, len(values))
	for _, value := range values {
		prefix, err := netip.ParsePrefix(value)
		if err != nil {
			panic(err)
		}
		out = append(out, prefix)
	}
	return out
}

func (h *Handler) isSTRM(path string) bool {
	return strmExtRE.MatchString(path)
}

func (h *Handler) getActiveTarget(nodeKey string, targets []string) string {
	h.activeMu.Lock()
	defer h.activeMu.Unlock()
	active := h.activeTarget[nodeKey]
	if active != "" && contains(targets, active) {
		return active
	}
	first := ""
	if len(targets) > 0 {
		first = targets[0]
		h.activeTarget[nodeKey] = first
	}
	return first
}

func (h *Handler) targetOrder(nodeKey string, targets []string) (string, []string) {
	active := h.getActiveTarget(nodeKey, targets)
	idx := indexOf(targets, active)
	if idx < 0 {
		return active, append([]string(nil), targets...)
	}
	out := append([]string{}, targets[idx:]...)
	out = append(out, targets[:idx]...)
	return active, out
}

func (h *Handler) markTargetHealthy(nodeKey string, targets []string, target, expectedActive string) bool {
	h.activeMu.Lock()
	defer h.activeMu.Unlock()
	current := h.activeTarget[nodeKey]
	if current == "" && len(targets) > 0 {
		current = targets[0]
	}
	if expectedActive != "" && current != expectedActive && current != target {
		return false
	}
	if contains(targets, target) {
		h.activeTarget[nodeKey] = target
		return true
	}
	return false
}

func contains(values []string, value string) bool {
	return indexOf(values, value) >= 0
}

func indexOf(values []string, value string) int {
	for i, item := range values {
		if item == value {
			return i
		}
	}
	return -1
}

func (h *Handler) makeDirectCandidates(rawPath, rawQuery string) []string {
	withQuery := func(value string) string {
		if rawQuery == "" {
			return value
		}
		sep := "?"
		if strings.Contains(value, "?") {
			sep = "&"
		}
		return value + sep + rawQuery
	}
	p := strings.TrimSpace(rawPath)
	if httpURLRE.MatchString(p) {
		return []string{withQuery(p)}
	}
	hostPart := strings.Split(strings.Split(strings.Split(p, "/")[0], "?")[0], "#")[0]
	if defaultPort80RE.MatchString(hostPart) {
		return []string{withQuery("http://" + p), withQuery("https://" + p)}
	}
	if defaultPort443RE.MatchString(hostPart) {
		return []string{withQuery("https://" + p), withQuery("http://" + p)}
	}
	return []string{withQuery("https://" + p), withQuery("http://" + p)}
}

func (h *Handler) closeBody(res *http.Response) {
	if res != nil && res.Body != nil {
		_ = res.Body.Close()
	}
}

func (h *Handler) logResponseReady(scope string, status int, fields map[string]any) {
	switch {
	case status >= http.StatusInternalServerError:
		h.log.Error(scope, "response ready", fields)
	case status >= http.StatusBadRequest:
		h.log.Warn(scope, "response ready", fields)
	default:
		h.log.Debug(scope, "response ready", fields)
	}
}

func retryableStatusLogFields(res *http.Response, fields map[string]any) map[string]any {
	if fields == nil {
		fields = map[string]any{}
	}
	if reason := retryableStatusReason(res); reason != "" {
		fields["reason"] = reason
	}
	fields = foldActualTargetLogField(fields, responseLogTarget(res))
	return fields
}

func responseReadyLogFields(ctx context.Context, res *http.Response, fields map[string]any) map[string]any {
	fields = withAccessLogFields(ctx, fields)
	fields = withRedirectLocationLogField(res, fields)
	return foldActualTargetLogField(fields, responseLogTarget(res))
}

func withRedirectLocationLogField(res *http.Response, fields map[string]any) map[string]any {
	if res == nil || !isRedirectStatus(res.StatusCode) {
		return fields
	}
	location := strings.TrimSpace(res.Header.Get("Location"))
	if location == "" {
		return fields
	}
	if fields == nil {
		fields = map[string]any{}
	}
	if u, err := url.Parse(location); err == nil && isCloud115Host(u) {
		location = u.Scheme + "://" + u.Hostname()
	}
	fields["location"] = location
	return fields
}

func responseLogTarget(res *http.Response) string {
	if res == nil || res.Request == nil || res.Request.URL == nil {
		return ""
	}
	return logging.FormatTarget(res.Request.URL.String())
}

func foldActualTargetLogField(fields map[string]any, actualTarget string) map[string]any {
	if actualTarget == "" {
		return fields
	}
	if target, ok := fields["target"]; ok && target != actualTarget {
		fields["nodeTarget"] = target
	}
	fields["target"] = actualTarget
	return fields
}

func setAccessLogTargetFields(ctx context.Context, fields map[string]any) {
	if location, ok := fields["location"]; ok {
		SetAccessLogField(ctx, "location", location)
	}
	nodeTarget, ok := fields["nodeTarget"]
	if !ok {
		return
	}
	if target, ok := fields["target"]; ok {
		SetAccessLogField(ctx, "target", target)
	}
	SetAccessLogField(ctx, "nodeTarget", nodeTarget)
}

func retryableStatusReason(res *http.Response) string {
	if res == nil {
		return ""
	}
	switch res.StatusCode {
	case http.StatusForbidden:
		status := strings.ToLower(res.Status)
		if strings.Contains(status, "forbidden direct host") {
			return "direct-host-not-allowed"
		}
		if strings.Contains(status, "forbidden raw host") {
			return "raw-host-not-allowed"
		}
		return "upstream-forbidden"
	case http.StatusNotFound:
		return "not-found"
	case http.StatusRequestedRangeNotSatisfiable:
		return "range-not-satisfiable"
	default:
		if res.StatusCode >= 500 {
			return "upstream-server-error"
		}
	}
	return ""
}

func (h *Handler) setLastResponse(slot **http.Response, res *http.Response) {
	if slot == nil {
		return
	}
	if *slot != nil && *slot != res {
		h.closeBody(*slot)
	}
	*slot = res
}

func isRetryableProtocolStatus(status int) bool {
	return status == 525 || status == 526 || status == 530
}

var errNoResponse = errors.New("no response")
