package proxy

import (
	"context"
	"io"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"embyproxy/internal/logging"
	"embyproxy/internal/storage"
	"embyproxy/internal/upstream"
)

const (
	// upstreamWarmIntervalDefault is deliberately low frequency: one tiny
	// request per transport per node every 30s. It sits well under the
	// transport's 90s IdleConnTimeout (and typical upstream keepalive
	// timeouts), so the same connection is reused instead of timing out of
	// the pool and paying a fresh TCP + TLS handshake on the next playback.
	upstreamWarmIntervalDefault = 30 * time.Second
	upstreamWarmIntervalMin     = 5 * time.Second
	upstreamWarmIntervalMax     = 24 * time.Hour
	// upstreamWarmPath is Emby's anonymous, tiny liveness endpoint. Any 1xx-5xx
	// response proves the socket and TLS session completed; the status code is
	// only logged, never used to change routing state.
	upstreamWarmPath = "/System/Ping"
	// A response is drained up to this many bytes and then closed. Ping bodies
	// are a few bytes; the cap only protects memory if an upstream answers with
	// a large error page, in which case the connection is closed instead of
	// being reused.
	upstreamWarmBodyLimit = 64 << 10
	upstreamWarmTimeout   = 8 * time.Second
)

// upstreamWarmInterval reads PROXY_UPSTREAM_WARM_INTERVAL_SEC: empty or
// invalid means the 30s default, 0 disables the warmer, anything below 5s is
// raised to 5s. Values above 24h are capped.
func upstreamWarmInterval() time.Duration {
	raw := strings.TrimSpace(os.Getenv("PROXY_UPSTREAM_WARM_INTERVAL_SEC"))
	if raw == "" {
		return upstreamWarmIntervalDefault
	}
	secs, err := strconv.Atoi(raw)
	if err != nil || secs < 0 {
		return upstreamWarmIntervalDefault
	}
	if secs == 0 {
		return 0
	}
	interval := time.Duration(secs) * time.Second
	if interval < upstreamWarmIntervalMin {
		return upstreamWarmIntervalMin
	}
	if interval > upstreamWarmIntervalMax {
		return upstreamWarmIntervalMax
	}
	return interval
}

// upstreamWarmClient is one no-redirect client borrowed from a proxy pool.
type upstreamWarmClient struct {
	name   string
	client *http.Client
}

// upstreamWarmClients lists the pools that carry traffic to an Emby upstream.
// The clients are new values but their transports are the exact ones the
// proxy uses, and Go keys the idle pool on the Transport, so a probe warms the
// connection the next real request will pick up. rawDirect is intentionally
// absent: it serves external direct-link hosts, not the Emby node target.
func (h *Handler) upstreamWarmClients() []upstreamWarmClient {
	type entry struct {
		name   string
		client *http.Client
	}
	entries := []entry{
		{name: "standard", client: h.noRedirectClient},
		{name: "playbackAction", client: h.playbackActionClient},
		{name: "playbackStream", client: h.playbackStreamClient},
	}
	out := make([]upstreamWarmClient, 0, len(entries))
	for _, e := range entries {
		if e.client == nil || e.client.Transport == nil {
			continue
		}
		// Never follow redirects here: a redirect could point at a different
		// host and warm a pool that the proxy never uses for this node.
		out = append(out, upstreamWarmClient{
			name:   e.name,
			client: newProxyHTTPClientWithTransport(false, e.client.Transport),
		})
	}
	return out
}

// StartUpstreamConnectionWarmer keeps one idle connection per proxy pool warm
// for each node's active upstream target. It exists because a cold pool makes
// playback start pay a full TCP + TLS handshake (observed ~290ms on a remote
// upstream) before the first byte of API or media can flow.
//
// The probe is best-effort and isolated from routing: it never marks a target
// healthy or unhealthy, never bans a line and never retries in a tight loop.
// A network failure is logged and the next tick simply tries again.
//
// Interval comes from PROXY_UPSTREAM_WARM_INTERVAL_SEC (default 30s, 0 turns
// the warmer off). It must stay below the transport's IdleConnTimeout and the
// upstream's own idle timeout or the connection will still be closed between
// probes.
func (h *Handler) StartUpstreamConnectionWarmer(ctx context.Context) {
	if h == nil || h.store == nil || ctx == nil {
		return
	}
	interval := upstreamWarmInterval()
	if interval <= 0 {
		h.log.Info("startup", "upstream connection warmer disabled", map[string]any{"event": "upstreamWarmerDisabled"})
		return
	}
	h.log.Info("startup", "upstream connection warmer started", map[string]any{
		"event":       "upstreamWarmerStarted",
		"intervalSec": int(interval / time.Second),
		"path":        upstreamWarmPath,
		"pools":       []string{"standard", "playbackAction", "playbackStream"},
	})
	go h.runUpstreamWarmLoop(ctx, interval)
}

func (h *Handler) runUpstreamWarmLoop(ctx context.Context, interval time.Duration) {
	// Warm once immediately so a freshly started process does not serve its
	// first playback from a cold pool while waiting for the first tick.
	h.warmUpstreamConnections(ctx)
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			h.warmUpstreamConnections(ctx)
		}
	}
}

// warmUpstreamConnections performs one sweep: for every stored node, probe its
// current active target on every proxy pool. Sweeps never overlap because the
// loop waits for this call to return before reading the next tick.
func (h *Handler) warmUpstreamConnections(ctx context.Context) {
	if h == nil || h.store == nil || ctx.Err() != nil {
		return
	}
	nodes, err := h.store.ListNodes(ctx, "admin")
	if err != nil {
		if ctx.Err() == nil {
			h.log.Warn("proxy", "upstream connection warm skipped", map[string]any{"event": "upstreamWarmListFailed", "error": err.Error()})
		}
		return
	}
	probes := h.upstreamWarmClients()
	if len(probes) == 0 {
		return
	}
	var wg sync.WaitGroup
	for _, node := range nodes {
		if ctx.Err() != nil {
			break
		}
		targets := storage.SplitTargets(node.Target)
		if len(targets) == 0 {
			continue
		}
		// Same key format and active-target rule as handleNode, so the probe
		// follows failover to whichever line real traffic is using.
		nodeKey := "admin:" + strings.ToLower(strings.TrimSpace(node.Name))
		target := h.getActiveTarget(nodeKey, targets)
		if target == "" {
			continue
		}
		wg.Add(1)
		go func(nodeName, target string) {
			defer wg.Done()
			h.warmUpstreamTarget(ctx, probes, nodeName, target)
		}(node.Name, target)
	}
	wg.Wait()
}

func (h *Handler) warmUpstreamTarget(ctx context.Context, probes []upstreamWarmClient, nodeName, target string) {
	endpoint := strings.TrimRight(target, "/") + upstreamWarmPath
	var wg sync.WaitGroup
	for _, probe := range probes {
		wg.Add(1)
		go func(p upstreamWarmClient) {
			defer wg.Done()
			h.probeUpstream(ctx, p, nodeName, target, endpoint)
		}(probe)
	}
	wg.Wait()
}

func (h *Handler) probeUpstream(ctx context.Context, probe upstreamWarmClient, nodeName, target, endpoint string) {
	if ctx.Err() != nil {
		return
	}
	probeCtx, cancel := context.WithTimeout(ctx, upstreamWarmTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(probeCtx, http.MethodGet, endpoint, nil)
	if err != nil {
		h.log.Warn("proxy", "upstream connection warm failed", map[string]any{
			"event":  "upstreamWarmFailed",
			"node":   nodeName,
			"target": logging.FormatTarget(target),
			"pool":   probe.name,
			"error":  err.Error(),
		})
		return
	}
	req.Header.Set("User-Agent", upstream.DefaultUserAgent)
	req.Header.Set("Accept", "*/*")
	started := time.Now()
	resp, err := probe.client.Do(req)
	if err != nil {
		if ctx.Err() == nil {
			h.log.Warn("proxy", "upstream connection warm failed", map[string]any{
				"event":   "upstreamWarmFailed",
				"node":    nodeName,
				"target":  logging.FormatTarget(target),
				"pool":    probe.name,
				"elapsed": time.Since(started).Milliseconds(),
				"error":   err.Error(),
			})
		}
		return
	}
	// Read to EOF before closing: that is what returns the connection to the
	// idle pool. Closing early makes net/http tear the socket down instead.
	_, drainErr := io.Copy(io.Discard, io.LimitReader(resp.Body, upstreamWarmBodyLimit))
	closeErr := resp.Body.Close()
	fields := map[string]any{
		"event":   "upstreamWarmed",
		"node":    nodeName,
		"target":  logging.FormatTarget(target),
		"pool":    probe.name,
		"status":  resp.StatusCode,
		"elapsed": time.Since(started).Milliseconds(),
	}
	if drainErr != nil || closeErr != nil {
		if drainErr != nil {
			fields["drainError"] = drainErr.Error()
		}
		if closeErr != nil {
			fields["closeError"] = closeErr.Error()
		}
		h.log.Debug("proxy", "upstream connection warm response incomplete", fields)
		return
	}
	h.log.Debug("proxy", "upstream connection warmed", fields)
}
