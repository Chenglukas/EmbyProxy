package proxy

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strings"

	"embyproxy/internal/config"
	"embyproxy/internal/identity"
	"embyproxy/internal/storage"
)

func isStreamLikeProxyPath(path string) bool {
	p := normalizedEmbyAPIPath(path)
	if strings.Contains(p, "/sessions/playing") || strings.Contains(p, "/playbackinfo") || strings.Contains(p, "/additionalparts") {
		return false
	}
	if streamingRE.MatchString(p) || playbackMediaExtRE.MatchString(p) {
		return true
	}
	if strings.Contains(p, "/videos/") || strings.Contains(p, "/audio/") || strings.Contains(p, "/smartstrm") ||
		strings.Contains(p, "/hls/") || strings.Contains(p, "/hls1/") || strings.Contains(p, "/dash/") {
		return true
	}
	return strings.Contains(p, "/items/") && (strings.Contains(p, "/download") || strings.Contains(p, "/stream") || strings.Contains(p, "/original") || strings.Contains(p, "/file"))
}

// runTargetWithRetry wraps one target attempt. A GET/HEAD that fails before a
// response exists is safe to send once more: the first connection may have
// been closed by the upstream, a load balancer or the transport while the
// client is still waiting. The retry runs on a fresh request/connection (the
// transport discards the broken one) and gets its own bounded timeout.
//
// If the client itself has already canceled, the response cannot be delivered.
// For the two cacheable GET shapes (images and exact bytes=0-0 stream probes)
// the retry still runs detached and fills the local cache for the next request.
func (h *Handler) runTargetWithRetry(ctx context.Context, r *http.Request, node storage.Node, parsed parsedRoute, body []byte, env config.ProxyEnv) (*http.Response, error) {
	fetch := func(attemptCtx context.Context) (*http.Response, error) {
		return h.handleOneTarget(attemptCtx, r, node, parsed, body, env)
	}
	res, err := h.runTargetAttempt(ctx, fetch)
	if err == nil || errors.Is(err, identity.ErrInvalidQueryEncoding) || errors.Is(err, errUpstreamTargetAttemptTimeout) {
		return res, err
	}
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		return res, err
	}
	if ctx.Err() == nil {
		// runTargetAttempt's per-attempt timer bounds only the wait for response
		// headers. Do not wrap the retry in a deadline-bearing context here:
		// that deadline would be inherited by the response body's request and
		// cancel a long download/stream as soon as this function returns.
		retryRes, retryErr := h.runTargetAttempt(ctx, fetch)
		if retryErr == nil {
			SetAccessLogField(ctx, "idempotentRetry", "success")
			return retryRes, nil
		}
		SetAccessLogField(ctx, "idempotentRetry", "failed")
		return retryRes, retryErr
	}
	if r.Method == http.MethodGet && h.shouldWarmAbortedGet(r, parsed) && AccessLogFields(ctx)["imageCacheWaitFailed"] != true {
		SetAccessLogField(ctx, "idempotentRetry", "warm-aborted")
		h.warmAbortedGet(r, node, parsed, body, env)
	}
	return res, err
}

func (h *Handler) shouldWarmAbortedGet(r *http.Request, parsed parsedRoute) bool {
	if r == nil {
		return false
	}
	if isImagePath(parsed.Path) {
		return true
	}
	if h.swr != nil && h.swr.eligible(r, parsed.Path) {
		return true
	}
	return isStreamLikeProxyPath(parsed.Path) && streamProbeRangeRE.MatchString(strings.TrimSpace(r.Header.Get("Range")))
}

func (h *Handler) warmAbortedGet(r *http.Request, node storage.Node, parsed parsedRoute, body []byte, env config.ProxyEnv) {
	if h == nil || r == nil {
		return
	}
	clone := r.Clone(context.Background())
	parsedCopy := parsed
	parsedCopy.URL = clone.URL
	bodyCopy := append([]byte(nil), body...)
	nodeCopy := node
	h.retryWarmWG.Add(1)
	go func() {
		defer h.retryWarmWG.Done()
		ctx, cancel := context.WithTimeout(context.Background(), h.targetTimeout())
		defer cancel()
		res, err := h.handleOneTarget(ctx, clone, nodeCopy, parsedCopy, bodyCopy, env)
		if err != nil || res == nil || res.Body == nil {
			return
		}
		defer res.Body.Close()
		if res.StatusCode < 200 || res.StatusCode >= 300 {
			return
		}
		if isImagePath(parsedCopy.Path) {
			// The image response body is wrapped by the disk-cache writer on the
			// normal media path; draining to EOF commits it for the next request.
			if h.ensureImageCache(ctx) == nil {
				return
			}
			if n, copyErr := io.Copy(io.Discard, res.Body); copyErr == nil {
				h.log.Debug("proxy", "aborted image GET warmed cache", map[string]any{"event": "idempotentRetryWarmed", "image": clone.URL.Path, "bytes": n})
			}
			return
		}
		if isAPISWRListPath(parsedCopy.Path) {
			// handleOneTarget's SWR miss path already read and stored the body
			// before returning; nothing more to drain for the next request.
			h.log.Debug("proxy", "aborted API GET warmed SWR cache", map[string]any{"event": "idempotentRetryWarmedSWR", "path": parsedCopy.Path})
			return
		}
		// Exact bytes=0-0 probe: one byte is enough to record the first-byte tap.
		if res.StatusCode == http.StatusPartialContent && res.ContentLength > 0 && res.ContentLength <= 1024 {
			_, _ = io.Copy(io.Discard, io.LimitReader(res.Body, 1024))
			h.log.Debug("proxy", "aborted stream probe warmed metadata", map[string]any{"event": "idempotentRetryWarmedProbe", "path": clone.URL.Path})
		}
	}()
}
