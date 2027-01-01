package proxy

import (
	"bytes"
	"compress/flate"
	"compress/gzip"
	"compress/zlib"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/andybalholm/brotli"
	"github.com/klauspost/compress/zstd"

	"embyproxy/internal/auth"
	"embyproxy/internal/capture"
	"embyproxy/internal/config"
	"embyproxy/internal/identity"
	"embyproxy/internal/storage"
)

const proxyRewriteBodyMaxBytes int64 = 10 * 1024 * 1024

var errProxyRewriteBodyTooLarge = errors.New("rewritable upstream response body is too large")

func (h *Handler) handleSTRM(ctx context.Context, r *http.Request, node storage.Node, parsed parsedRoute, sourceURL *url.URL, body []byte, env config.ProxyEnv) (*http.Response, error) {
	snap, err := requestIdentity(h.ids, r, node)
	if err != nil {
		return nil, err
	}
	headers := cloneHeader(r.Header)
	applyIdentityToResourceURL(snap, sourceURL, headers, node)
	stripProxyMetadataHeaders(headers)
	headers.Del("Range")
	headers.Del("If-Range")
	setProxyUA(snap, headers, node)
	applyIdentity(snap, headers, node)
	capture.SetMeta(r, map[string]any{"mode": "proxy", "node": parsed.Name, "secret": node.Secret, "stage": "strm-source", "targetUrl": sourceURL.String(), "outboundHeaders": headers})
	res, err := h.doFetch(ctx, h.playbackActionClient, sourceURL, http.MethodGet, headers, nil)
	if err != nil {
		capture.SetMeta(r, map[string]any{"mode": "proxy", "node": parsed.Name, "secret": node.Secret, "stage": "strm-source-failed", "targetUrl": sourceURL.String(), "outboundHeaders": headers})
		return nil, err
	}
	if res.StatusCode < 200 || res.StatusCode >= 300 {
		return res, nil
	}
	defer res.Body.Close()
	raw, _, err := readProxyRewriteResponseBody(res)
	if err != nil {
		capture.SetErrorMeta(r, "strm-parse-error", err, map[string]any{
			"mode":      "proxy",
			"node":      parsed.Name,
			"secret":    node.Secret,
			"stage":     "strm-parse-error",
			"targetUrl": sourceURL.String(),
			"meta": map[string]any{
				"error":                     err.Error(),
				"strmReadError":             err.Error(),
				"strmSourceStatus":          res.StatusCode,
				"strmSourceContentEncoding": strings.TrimSpace(res.Header.Get("Content-Encoding")),
				"strmSourceContentType":     strings.TrimSpace(res.Header.Get("Content-Type")),
				"strmSourceContentLength":   strings.TrimSpace(res.Header.Get("Content-Length")),
			},
		})
		return textResponse(http.StatusBadGateway, "Bad Gateway", nil), nil
	}
	line := ""
	for _, item := range lineBreakRE.Split(strings.TrimSpace(string(raw)), -1) {
		item = strings.TrimSpace(item)
		if item != "" && !strings.HasPrefix(item, "#") {
			line = item
			break
		}
	}
	if !httpURLRE.MatchString(line) {
		capture.SetMeta(r, map[string]any{"mode": "proxy", "node": parsed.Name, "secret": node.Secret, "stage": "strm-bad-target", "targetUrl": sourceURL.String()})
		return textResponse(http.StatusBadRequest, "Bad STRM", nil), nil
	}
	targetURL, err := url.Parse(line)
	if err != nil || (targetURL.Scheme != "http" && targetURL.Scheme != "https") {
		capture.SetMeta(r, map[string]any{"mode": "proxy", "node": parsed.Name, "secret": node.Secret, "stage": "strm-bad-protocol", "targetUrl": line})
		return textResponse(http.StatusBadRequest, "Bad STRM URL", nil), nil
	}
	capture.SetMeta(r, map[string]any{"mode": "direct", "node": parsed.Name, "secret": node.Secret, "stage": "strm-direct", "targetUrl": targetURL.String()})
	directRes, err := h.handleDirect(ctx, r, targetURL.String(), env, node, body)
	if err != nil {
		return nil, err
	}
	mode := "proxy"
	if directRes.StatusCode >= 300 && directRes.StatusCode < 400 {
		mode = "direct"
	}
	h.registerPlayback(r, storage.PlaybackInput{Node: node, RequestIP: authClientIP(h, r), Headers: r.Header, Status: directRes.StatusCode, RespHeader: directRes.Header, IsPlayback: true, Mode: mode, RequestURL: r.URL.RequestURI(), Method: r.Method, RequestBody: body})
	return directRes, nil
}

func progressThrottleKey(nodeName, clientIP, deviceID, sessionID string, requestURL *url.URL, body []byte) (string, error) {
	playSessionID, err := playSessionIDFromProgress(requestURL, body)
	if err != nil {
		return "", err
	}
	nodeName = strings.ToLower(strings.TrimSpace(nodeName))
	if nodeName == "" {
		nodeName = "unknown"
	}
	if playSessionID != "" {
		return nodeName + "|play|" + playSessionID, nil
	}
	return strings.Join([]string{nodeName, strings.TrimSpace(clientIP), strings.TrimSpace(deviceID), strings.TrimSpace(sessionID)}, "|"), nil
}

func playSessionIDFromProgress(requestURL *url.URL, body []byte) (string, error) {
	var payload map[string]any
	// Bodyless progress reports remain supported, but a query ID must not hide invalid JSON.
	if len(body) > 0 {
		if err := json.Unmarshal(body, &payload); err != nil {
			return "", fmt.Errorf("decode playback progress: %w", err)
		}
	}
	if requestURL != nil {
		for _, name := range []string{"PlaySessionId", "playSessionId", "play_session_id"} {
			if value := strings.TrimSpace(requestURL.Query().Get(name)); value != "" {
				return value, nil
			}
		}
	}
	for _, name := range []string{"PlaySessionId", "playSessionId", "play_session_id"} {
		if value, ok := payload[name].(string); ok {
			if value = strings.TrimSpace(value); value != "" {
				return value, nil
			}
		}
	}
	return "", nil
}

func (h *Handler) handleMediaProxy(ctx context.Context, r *http.Request, node storage.Node, parsed parsedRoute, targetURL *url.URL, body []byte, env config.ProxyEnv, isPlaybackAPI, isImageAPI, isAdditionalPartsAPI bool, reqOrigin, clientIP string) (*http.Response, error) {
	snap, err := requestIdentity(h.ids, r, node)
	if err != nil {
		return nil, err
	}
	playbackOccurredAt := playbackRequestOccurredAt(r.Context())
	if r.Method == http.MethodPost && isSessionsPlayingLifecyclePath(parsed.Path) {
		// Lifecycle state must be durable before the upstream call and before
		// the response returns: later progress/stop ordering depends on it.
		h.recordPlaybackState(ctx, storage.PlaybackInput{Node: node, RequestIP: clientIP, Headers: r.Header, IsPlayback: true, Mode: "proxy", RequestURL: r.URL.RequestURI(), Method: r.Method, RequestBody: body, OccurredAt: playbackOccurredAt, PlaybackStateOnly: true})
	}
	outboundHeaders := cloneHeader(r.Header)
	isStreamingMedia := isPlaybackStreamRequest(r, targetURL)
	if node.Impersonate && isStreamingMedia && !isImageAPI && !isSmartStrmPath(targetURL.Path) && snap.SourceDeviceID == "" {
		source, lookupErr := h.ids.KnownStreamSource(parsed.Name, targetURL)
		if lookupErr != nil {
			return nil, lookupErr
		}
		if source != "" {
			if node.SharedDeviceIdentity {
				snap = h.ids.ResolveShared(node.ImpersonateProfile, source)
			} else {
				snap = h.ids.Resolve(node.ImpersonateProfile, source)
			}
		}
	}
	switch {
	case isStreamingMedia && !isImageAPI:
		// Impersonated streams are fully converged by NormalizeImpersonatedResource
		// below; rewriting them here first would move server-issued query tokens away.
	case isImageAPI || isAdditionalPartsAPI:
		applyIdentityToResourceURL(snap, targetURL, outboundHeaders, node)
	default:
		applyIdentityToURL(snap, targetURL, outboundHeaders, node)
	}
	smart := node.DirectPlay == storage.DirectPlaySmart
	if smart {
		node.DirectExternal = false
	}
	smartStream := smart && isPlaybackAPI && !isImageAPI && isStreamingMedia && smartStreamPath(targetURL)
	probeDirectExternalRedirect := node.DirectExternal && isPlaybackAPI && !isImageAPI && isStreamingMedia
	hClean := buildCleanProxyHeaders(snap, outboundHeaders, targetURL, node, env, isStreamingMedia)
	if targetURL.Query().Get("api_key") == "" {
		if apiKey := r.URL.Query().Get("api_key"); apiKey != "" {
			q := targetURL.Query()
			q.Set("api_key", apiKey)
			targetURL.RawQuery = q.Encode()
		}
	}
	// Image, stream, and smartstrm clients do not send Emby identity headers.
	// Converge after header rewriting and api_key restoration so neither step can put them back.
	if node.Impersonate {
		var kind string
		switch {
		case isImageAPI:
			kind = identity.ResourceImage
		case isStreamingMedia && isSmartStrmPath(targetURL.Path):
			kind = identity.ResourceSmartSTRM
		case isStreamingMedia:
			kind = identity.ResourceStream
		}
		if err := identity.NormalizeImpersonatedResource(targetURL, hClean, snap, kind); err != nil {
			return nil, err
		}
	}
	stage := "media-proxy"
	if isImageAPI {
		stage = "image-proxy"
	} else if isAdditionalPartsAPI {
		stage = "additionalparts-proxy"
	}
	progressKey := ""
	if isSessionsPlayingProgressPath(targetURL.Path) && r.Method != http.MethodOptions && h.progressThrottle != nil {
		deviceID := r.Header.Get("X-Emby-Device-Id")
		sessionID := targetURL.Query().Get("SessionId")
		if sessionID == "" {
			sessionID = targetURL.Query().Get("sessionId")
		}
		key, err := progressThrottleKey(parsed.Name, clientIP, deviceID, sessionID, targetURL, body)
		if err != nil {
			// This parse only selects a throttle key. Let upstream validate the intact request.
			SetAccessLogField(ctx, "progressThrottle", "bypass")
			SetAccessLogField(ctx, "progressThrottleReason", "invalid-json")
			SetAccessLogField(ctx, "progressThrottleError", err.Error())
		} else {
			progressKey = key
			if _, ok := h.progressThrottle.Get(key); ok {
				capture.SetMeta(r, map[string]any{"mode": "proxy", "node": parsed.Name, "secret": node.Secret, "stage": "progress-throttle", "targetUrl": targetURL.String(), "outboundHeaders": hClean})
				h.registerPlayback(r, storage.PlaybackInput{Node: node, RequestIP: clientIP, Headers: r.Header, Status: http.StatusNoContent, IsPlayback: true, Mode: "proxy", RequestURL: r.URL.RequestURI(), Method: r.Method, RequestBody: body, OccurredAt: playbackOccurredAt})
				return textResponse(http.StatusNoContent, "", http.Header{"Cache-Control": []string{"no-store"}}), nil
			}
		}
	}
	if r.Method == http.MethodPost && isSessionsPlayingLifecyclePath(targetURL.Path) {
		// Only accepted (not throttle-duplicated) lifecycle requests reach this
		// point; they invalidate the lists whose contents can change now.
		h.maybeInvalidateSWRForMutation(r, parsed.Name, targetURL.Path)
		if !isSessionsPlayingProgressPath(targetURL.Path) {
			// Playing/Stopped are synchronous, so wait for every already queued
			// async Progress of this play session before forwarding the
			// lifecycle event. This prevents a slow progress report from
			// reaching upstream after the stop and resurrecting the session.
			deviceID := r.Header.Get("X-Emby-Device-Id")
			sessionID := targetURL.Query().Get("SessionId")
			if sessionID == "" {
				sessionID = targetURL.Query().Get("sessionId")
			}
			if key, keyErr := progressThrottleKey(parsed.Name, clientIP, deviceID, sessionID, targetURL, body); keyErr == nil {
				if waitErr := h.waitProgressSession(ctx, key); waitErr != nil {
					return nil, waitErr
				}
			}
		}
	}
	// Playback progress is best-effort telemetry: accept it immediately and
	// forward upstream off the client path. Only well-formed reports take this
	// branch; malformed JSON keeps the synchronous upstream validation path.
	// The throttle window opens at acceptance, so the player cannot queue an
	// unbounded number of background forwards for the same play session.
	if progressKey != "" && r.Method == http.MethodPost && isPlaybackAPI && !isImageAPI {
		h.progressThrottle.Set(progressKey, 1, time.Duration(h.cfg.Defaults.ProgressThrottleMS)*time.Millisecond)
		SetAccessLogField(ctx, "progressForward", "async")
		SetAccessLogField(ctx, accessLogFieldUpstreamPool, upstreamPoolPlaybackAction)
		capture.SetMeta(r, map[string]any{"mode": "proxy", "node": parsed.Name, "secret": node.Secret, "stage": "progress-async", "targetUrl": targetURL.String(), "outboundHeaders": hClean})
		h.registerPlayback(r, storage.PlaybackInput{Node: node, RequestIP: clientIP, Headers: r.Header, Status: http.StatusNoContent, IsPlayback: true, Mode: "proxy", Route: "proxy", RequestURL: r.URL.RequestURI(), Method: r.Method, RequestBody: body, OccurredAt: playbackOccurredAt})
		swrMeta := apiSWRMetaForRequest(r, parsed.Name, targetURL.Path)
		h.forwardProgressAsync(progressKey, requestID(r, h.log), parsed.Name, targetURL, r.Method, hClean, body, swrMeta)
		return textResponse(http.StatusNoContent, "", http.Header{"Cache-Control": []string{"no-store"}}), nil
	}
	cacheKey := ""
	var imageCache *imageDiskCache
	var imageCacheFill *imageCacheFill
	finishImageCacheFill := func() {}
	if isImageAPI {
		if width, _ := imageCacheVariant(targetURL); width > 0 && strings.Contains(normalizedEmbyAPIPath(targetURL.Path), "/images/primary") {
			h.imageWidth.observe(width)
		}
		capture.SetMeta(r, map[string]any{"mode": "proxy", "node": parsed.Name, "secret": node.Secret, "stage": "image-preflight", "targetUrl": targetURL.String()})
		imageCache = h.ensureImageCache(ctx)
		cacheKey = imageCacheKeyFor(parsed.Name, targetURL, imageCache != nil && imageCache.opts.UnifyVariants)
		if imageCache == nil {
			SetAccessLogField(ctx, "imageCache", "disabled")
		} else if !imageCacheLookupMethod(r.Method) {
			SetAccessLogField(ctx, "imageCache", "bypass")
			SetAccessLogField(ctx, "imageCacheReason", "method")
		} else if r.Header.Get("Range") != "" {
			SetAccessLogField(ctx, "imageCache", "bypass")
			SetAccessLogField(ctx, "imageCacheReason", "range")
		} else if cached, ok, meta := imageCache.getWithMeta(r, cacheKey, reqOrigin, env); ok {
			SetAccessLogField(ctx, "imageCache", "hit")
			setImageCacheHitFields(ctx, meta)
			capture.SetMeta(r, map[string]any{"mode": "proxy", "node": parsed.Name, "secret": node.Secret, "stage": "image-cache-hit", "targetUrl": targetURL.String()})
			return cached, nil
		} else {
			fill, leader := imageCache.beginFill(cacheKey)
			if !leader {
				SetAccessLogField(ctx, "imageCache", "wait")
				capture.SetMeta(r, map[string]any{"mode": "proxy", "node": parsed.Name, "secret": node.Secret, "stage": "image-cache-wait", "targetUrl": targetURL.String()})
				waitStarted := time.Now()
				if err := imageCache.waitFill(ctx, fill); err != nil {
					SetAccessLogField(ctx, "imageCacheWaitFailed", true)
					capture.SetErrorMeta(r, "image-cache-wait", err, map[string]any{"meta": map[string]any{"targetAttemptMs": time.Since(waitStarted).Milliseconds()}})
					return nil, err
				}
				if cached, ok, meta := imageCache.getWithMeta(r, cacheKey, reqOrigin, env); ok {
					SetAccessLogField(ctx, "imageCache", "hit")
					setImageCacheHitFields(ctx, meta)
					SetAccessLogField(ctx, "imageCacheCoalesced", true)
					capture.SetMeta(r, map[string]any{"mode": "proxy", "node": parsed.Name, "secret": node.Secret, "stage": "image-cache-hit", "targetUrl": targetURL.String()})
					return cached, nil
				}
				SetAccessLogField(ctx, "imageCache", "miss")
				SetAccessLogField(ctx, "imageCacheCoalesced", true)
			} else {
				imageCacheFill = fill
				finishImageCacheFill = func() {
					imageCache.finishFill(imageCacheFill)
				}
				SetAccessLogField(ctx, "imageCache", "miss")
			}
		}
		capture.SetMeta(r, map[string]any{"mode": "proxy", "node": parsed.Name, "secret": node.Secret, "stage": "image-limit-wait", "targetUrl": targetURL.String()})
		limitStarted := time.Now()
		release, err := h.acquireImageRequestSlot(ctx, parsed.Name)
		if err != nil {
			finishImageCacheFill()
			capture.SetErrorMeta(r, "image-limit-wait", err, map[string]any{"outboundHeaders": hClean, "meta": map[string]any{"targetAttemptMs": time.Since(limitStarted).Milliseconds()}})
			return nil, err
		}
		defer release()
	}
	capture.SetMeta(r, map[string]any{"mode": "proxy", "node": parsed.Name, "secret": node.Secret, "stage": stage, "targetUrl": targetURL.String(), "outboundHeaders": hClean})
	var client *http.Client
	switch {
	case smartStream:
		client = smartStreamClient(h.playbackStreamClient)
	case probeDirectExternalRedirect:
		client = h.playbackStreamProbeClient
	case isImageAPI:
		client = h.imageFollowClient
	case isStreamingMedia:
		client = h.playbackStreamClient
	case isPlaybackAPI || isAdditionalPartsAPI:
		client = h.playbackActionClient
	default:
		client = h.defaultFollowClient
	}
	fetchStarted := time.Now()
	var res *http.Response
	if isStreamingMedia && !isImageAPI && !probeDirectExternalRedirect {
		if local, ok := h.localStreamProbe(r, targetURL, hClean, clientIP); ok {
			res = local
			SetAccessLogField(ctx, "streamProbe", "local")
		}
	}
	if res == nil {
		if h.hotCache != nil && isStreamingMedia && !isImageAPI && !probeDirectExternalRedirect {
			res, err = h.fetchHot(ctx, client, r, targetURL, hClean, clientIP)
		} else {
			res, err = h.doFetch(ctx, client, targetURL, r.Method, hClean, body)
		}
		if err != nil {
			finishImageCacheFill()
			capture.SetErrorMeta(r, stage, err, map[string]any{"meta": map[string]any{"targetAttemptMs": time.Since(fetchStarted).Milliseconds()}})
			return nil, err
		}
		if isStreamingMedia && !isImageAPI && !probeDirectExternalRedirect {
			h.rememberStreamProbe(r, targetURL, hClean, clientIP, res)
		}
	}
	route := ""
	if isStreamingMedia && !isImageAPI {
		route = streamRoute(res, targetURL)
		if isRedirectStatus(res.StatusCode) && res.Header.Get("Location") != "" {
			base := targetURL
			if res.Request != nil && res.Request.URL != nil {
				base = res.Request.URL
			}
			destination, parseErr := base.Parse(res.Header.Get("Location"))
			if parseErr == nil {
				if overLimitNotice(destination) {
					route = "restricted"
				} else if smartStream && route != "restricted" && cloud115Target(destination) {
					closeResponseBody(res)
					return h.cloudRedirect(ctx, r, node, destination, env, "upstream-redirect"), nil
				}
			}
		}
	}
	if probeDirectExternalRedirect && isRedirectStatus(res.StatusCode) && res.Header.Get("Location") != "" {
		base := targetURL
		if parsedBase, err := url.Parse(node.Target); err == nil && parsedBase.Host != "" {
			base = parsedBase
		}
		capture.SetMeta(r, map[string]any{"mode": "proxy", "node": parsed.Name, "secret": node.Secret, "stage": "playback-redirect", "targetUrl": targetURL.String(), "outboundHeaders": hClean})
		out, err := h.finishGeneralResponse(ctx, r, res, node, parsed, targetURL, base, hClean, env, reqOrigin, false, false, isStreamingMedia)
		if err != nil {
			finishImageCacheFill()
			return nil, err
		}
		mode := playbackRedirectMode(r, out)
		stage := "playback-redirect"
		playbackTargetURL := targetURL.String()
		if mode == "direct" {
			stage = "playback-direct-302"
			playbackTargetURL = strings.TrimSpace(out.Header.Get("Location"))
			if route != "restricted" {
				route = "external"
				if u, err := url.Parse(playbackTargetURL); err == nil && cloud115Target(u) {
					route = "cloud115"
					playbackTargetURL = u.Scheme + "://" + u.Hostname()
				}
			}
		}
		capture.SetMeta(r, map[string]any{"mode": mode, "stage": stage, "targetUrl": playbackTargetURL})
		h.registerPlayback(r, storage.PlaybackInput{Node: node, RequestIP: clientIP, Headers: r.Header, Status: out.StatusCode, RespHeader: out.Header, IsPlayback: true, Mode: mode, Route: route, RequestURL: r.URL.RequestURI(), Method: r.Method, RequestBody: body, OccurredAt: playbackOccurredAt})
		return out, nil
	}
	// A 403 is returned as-is; retries are left to the client.
	if isImageAPI && res.StatusCode == http.StatusTooManyRequests {
		h.noteImageRateLimited(parsed.Name, res.Header.Get("Retry-After"))
	}
	headers := cloneHeader(res.Header)
	addCORSHeaders(headers, reqOrigin, env)
	headers.Set("Access-Control-Expose-Headers", "Accept-Ranges, Content-Range, Content-Length, Content-Type")
	if isStreamingMedia {
		fillContentLengthFromContentRange(headers)
		if res.StatusCode == http.StatusPartialContent || res.Header.Get("Content-Range") != "" || acceptRangesBytesRE.MatchString(res.Header.Get("Accept-Ranges")) {
			headers.Set("Accept-Ranges", "bytes")
		} else {
			headers.Del("Accept-Ranges")
		}
		headers.Set("Cache-Control", "no-store, no-transform")
		if m3u8PathRE.MatchString(targetURL.Path) {
			headers.Set("Content-Type", "application/vnd.apple.mpegurl")
		}
	}
	setStreamingRangeAccessLogFields(ctx, r, targetURL, headers, isStreamingMedia)
	if isImageAPI {
		headers.Del("Set-Cookie")
		headers.Del("Vary")
		// A cached Emby image is content addressed (item id + tag), so the client
		// can keep it for the configured window instead of revalidating every
		// minute. Without the disk cache there is nothing to revalidate against,
		// so the short historical value stays in place.
		cacheControl := fmt.Sprintf("public, max-age=%d, s-maxage=%d", imageCacheDefaultClientMaxAge, imageCacheDefaultClientMaxAge)
		if control := imageCache.clientCacheControl(); control != "" {
			cacheControl = control
		}
		setImageCacheControl(headers, res.StatusCode, cacheControl)
		if imageCache != nil {
			if imageCache.wrapStore(r, cacheKey, res, headers, finishImageCacheFill) {
				finishImageCacheFill = func() {}
			} else if imageCache.storeNegative(r, cacheKey, res, headers) {
				// Wake coalesced waiters: they re-check the cache and receive the
				// same negative status without issuing their own upstream fetch.
				finishImageCacheFill()
			}
		}
		finishImageCacheFill()
	}
	finalRes := res
	rewriteList := isPlaybackAPI && shouldRewriteHLS(r, res, headers, targetURL)
	if rewriteList {
		rewriteList, err = verifyHLSRange(res, r.Header.Get("Range"))
		if err != nil {
			closeResponseBody(res)
			return nil, err
		}
	}
	if rewriteList {
		prefix := routePrefix(parsed.Name, node.Secret)
		deleteHeaders(headers, "ETag", "Content-Digest", "Digest", "Repr-Digest", "Accept-Ranges", "Content-Range")
		// The player sees the requested URL, not the final URL of an upstream
		// redirect followed by our client. shouldRewriteHLS excludes foreign hosts.
		var redirected *url.URL
		if res.Request != nil && res.Request.URL != nil && res.Request.URL.EscapedPath() != targetURL.EscapedPath() {
			redirected = res.Request.URL
		}
		finalRes, err = rewriteProxyResponseBody(res, headers, func(raw []byte) []byte {
			return rewriteHLS(raw, prefix, node, redirected)
		})
		if err != nil {
			return nil, err
		}
		// The upstream byte offsets no longer describe the rewritten list.
		finalRes.StatusCode, finalRes.Status = http.StatusOK, "200 OK"
	} else if out, ok, err := h.rewriteMediaSourceResponse(ctx, r, res, headers, node, parsed, targetURL, targetURL, hClean); err != nil {
		return nil, err
	} else if ok {
		finalRes = out
	} else {
		res.Header = headers
	}
	// Only accepted progress reports establish a window for synthetic success responses.
	if progressKey != "" && finalRes.StatusCode >= 200 && finalRes.StatusCode < 300 {
		h.progressThrottle.Set(progressKey, 1, time.Duration(h.cfg.Defaults.ProgressThrottleMS)*time.Millisecond)
	}
	if r.Method == http.MethodPost && isSessionsPlayingLifecyclePath(targetURL.Path) && finalRes.StatusCode >= 200 && finalRes.StatusCode < 300 {
		// The lifecycle change is now applied upstream; invalidate again so a
		// list fetched while the request was in flight cannot persist stale data.
		h.maybeInvalidateSWRForMutation(r, parsed.Name, targetURL.Path)
	}
	h.registerPlayback(r, storage.PlaybackInput{Node: node, RequestIP: clientIP, Headers: r.Header, Status: finalRes.StatusCode, RespHeader: finalRes.Header, IsPlayback: isPlaybackAPI || isStreamingMedia, Mode: "proxy", Route: route, RequestURL: r.URL.RequestURI(), Method: r.Method, RequestBody: body, OccurredAt: playbackOccurredAt})
	if isStreamingMedia && !isImageAPI {
		markStreamResumeCandidate(finalRes, "playback")
	}
	return finalRes, nil
}

func isPlaybackStreamRequest(r *http.Request, targetURL *url.URL) bool {
	if r == nil || targetURL == nil || (r.Method != http.MethodGet && r.Method != http.MethodHead) {
		return false
	}
	path := normalizedEmbyAPIPath(targetURL.Path)
	if strings.Contains(path, "/sessions/playing") || strings.Contains(path, "/playbackinfo") || strings.Contains(path, "/additionalparts") {
		return false
	}
	if streamingRE.MatchString(path) || playbackMediaExtRE.MatchString(path) {
		return true
	}
	if isPlaybackEndpointPath(path) {
		return true
	}
	if strings.Contains(path, "/smartstrm") || strings.Contains(path, "/hls/") || strings.Contains(path, "/hls1/") || strings.Contains(path, "/dash/") {
		return true
	}
	if strings.Contains(path, "/items/") && (strings.Contains(path, "/download") || strings.Contains(path, "/stream") || strings.Contains(path, "/file")) {
		return true
	}
	if strings.Contains(path, "/videos/") {
		return r.Header.Get("Range") != "" || strings.Contains(path, "/stream") || strings.Contains(path, "/original")
	}
	if strings.Contains(path, "/audio/") {
		return r.Header.Get("Range") != "" || strings.Contains(path, "/stream") || strings.Contains(path, "/universal") || strings.Contains(path, "/original")
	}
	return false
}

func setStreamingRangeAccessLogFields(ctx context.Context, r *http.Request, targetURL *url.URL, headers http.Header, isStreamingMedia bool) {
	if !shouldLogStreamingRangeFields(targetURL, isStreamingMedia) {
		return
	}
	if rg := strings.TrimSpace(r.Header.Get("Range")); rg != "" {
		SetAccessLogField(ctx, "range", rg)
	}
	if cr := strings.TrimSpace(headers.Get("Content-Range")); cr != "" {
		SetAccessLogField(ctx, "contentRange", cr)
	}
}

func shouldLogStreamingRangeFields(targetURL *url.URL, isStreamingMedia bool) bool {
	if !isStreamingMedia || targetURL == nil {
		return false
	}
	path := strings.ToLower(targetURL.Path)
	return !strings.Contains(path, "/sessions/playing")
}

func (h *Handler) finishGeneralResponse(ctx context.Context, r *http.Request, res *http.Response, node storage.Node, parsed parsedRoute, targetURL *url.URL, base *url.URL, currentHeaders http.Header, env config.ProxyEnv, reqOrigin string, isStatic, isImageAPI, isStreaming bool) (*http.Response, error) {
	headers := cloneHeader(res.Header)
	addCORSHeaders(headers, reqOrigin, env)
	selfPrefix := routePrefix(parsed.Name, node.Secret)
	rewriteSetCookieHeaders(headers, selfPrefix)
	if isStatic {
		headers.Set("Access-Control-Allow-Origin", "*")
		headers.Del("Vary")
		headers.Del("Set-Cookie")
		headers.Set("Cache-Control", "public, max-age=31536000, s-maxage=86400")
	} else if isImageAPI {
		headers.Del("Set-Cookie")
		headers.Del("Vary")
		setImageCacheControl(headers, res.StatusCode, "public, max-age=2592000, s-maxage=2592000, immutable")
	} else if isStreaming {
		headers.Set("Cache-Control", "no-store, no-transform")
		fillContentLengthFromContentRange(headers)
	}
	if loc := headers.Get("Location"); loc != "" {
		rewritten, direct, directURL := h.rewriteLocation(r, loc, node, parsed, base, selfPrefix)
		if direct {
			_ = res.Body.Close()
			capture.SetMeta(r, map[string]any{"mode": "direct", "node": parsed.Name, "secret": node.Secret, "stage": "location-direct", "targetUrl": directURL})
			return h.handleDirect(ctx, r, directURL, env, node, nil)
		}
		if rewritten != "" {
			headers.Set("Location", rewritten)
		}
	}
	ct := strings.ToLower(headers.Get("Content-Type"))
	rewriteWithStage := func(stage string, rewrite func([]byte) []byte) (*http.Response, error) {
		capture.SetMeta(r, map[string]any{"mode": "proxy", "node": parsed.Name, "secret": node.Secret, "stage": stage, "targetUrl": targetURL.String(), "outboundHeaders": currentHeaders})
		out, err := rewriteProxyResponseBody(res, headers, rewrite)
		if err != nil {
			capture.SetErrorMeta(r, stage, err, map[string]any{"meta": map[string]any{
				"error":           err.Error(),
				"errorClass":      "response-rewrite",
				"upstreamStatus":  res.StatusCode,
				"contentEncoding": strings.TrimSpace(headers.Get("Content-Encoding")),
				"contentType":     strings.TrimSpace(headers.Get("Content-Type")),
				"contentLength":   strings.TrimSpace(headers.Get("Content-Length")),
			}})
			return nil, err
		}
		return out, nil
	}
	if res.StatusCode == http.StatusOK && (strings.Contains(ct, "application/vnd.apple.mpegurl") || strings.Contains(ct, "application/x-mpegurl") || strings.Contains(ct, "application/dash+xml")) {
		return rewriteWithStage("manifest-rewrite", func(raw []byte) []byte {
			rewritten := h.rewriteBodyLinks(ctx, string(raw), schemeHost(r)+r.URL.RequestURI(), node, parsed.Name, node.Secret)
			return []byte(rewritten)
		})
	}
	if out, ok, err := h.rewriteMediaSourceResponse(ctx, r, res, headers, node, parsed, targetURL, base, currentHeaders); err != nil {
		return nil, err
	} else if ok {
		return out, nil
	}
	if res.StatusCode == http.StatusOK && strings.Contains(ct, "application/json") && isSystemInfoPath(parsed.Path) {
		return rewriteWithStage("systeminfo-rewrite", func(raw []byte) []byte {
			rewritten, _ := rewriteSystemInfoAddresses(raw, schemeHost(r)+selfPrefix)
			return rewritten
		})
	}
	res.Header = headers
	if isStreaming {
		markStreamResumeCandidate(res, "stream")
	}
	return res, nil
}

func (h *Handler) rewriteMediaSourceResponse(ctx context.Context, r *http.Request, res *http.Response, headers http.Header, node storage.Node, parsed parsedRoute, targetURL, base *url.URL, currentHeaders http.Header) (*http.Response, bool, error) {
	if res == nil || res.StatusCode != http.StatusOK || node.DirectExternal {
		return res, false, nil
	}
	stage := mediaSourceJSONRewriteStage(parsed.Path)
	if stage == "" || !strings.Contains(strings.ToLower(headers.Get("Content-Type")), "application/json") {
		return res, false, nil
	}
	selfPrefix := routePrefix(parsed.Name, node.Secret)
	capture.SetMeta(r, map[string]any{"mode": "proxy", "node": parsed.Name, "secret": node.Secret, "stage": stage, "targetUrl": targetURL.String(), "outboundHeaders": currentHeaders})
	origin := schemeHost(r)
	out, err := rewriteProxyResponseBody(res, headers, func(raw []byte) []byte {
		if rewritten, ok := rewriteMediaSourceJSONURLs(raw, origin, selfPrefix, base, false, func(value string, direct bool) string {
			if direct && node.DirectPlay == storage.DirectPlaySmart {
				if u, err := url.Parse(value); err == nil && cloud115Target(u) {
					SetAccessLogField(ctx, "cloud115Candidate", true)
					return h.signedMediaLink(origin, selfPrefix, cloudLinkPath, value)
				}
			}
			return h.signedRawLink(origin, selfPrefix, value)
		}); ok {
			return rewritten
		}
		return raw
	})
	if err != nil {
		capture.SetErrorMeta(r, stage, err, map[string]any{"meta": map[string]any{
			"error":           err.Error(),
			"errorClass":      "response-rewrite",
			"upstreamStatus":  res.StatusCode,
			"contentEncoding": strings.TrimSpace(headers.Get("Content-Encoding")),
			"contentType":     strings.TrimSpace(headers.Get("Content-Type")),
			"contentLength":   strings.TrimSpace(headers.Get("Content-Length")),
		}})
		return nil, false, err
	}
	return out, true, nil
}

func readProxyRewriteBody(body io.Reader) ([]byte, error) {
	raw, err := io.ReadAll(io.LimitReader(body, proxyRewriteBodyMaxBytes+1))
	if err != nil {
		return nil, err
	}
	if int64(len(raw)) > proxyRewriteBodyMaxBytes {
		return nil, errProxyRewriteBodyTooLarge
	}
	return raw, nil
}

func rewriteProxyResponseBody(res *http.Response, headers http.Header, rewrite func([]byte) []byte) (*http.Response, error) {
	defer res.Body.Close()
	raw, encodings, err := readProxyRewriteResponseBody(res)
	if err != nil {
		return nil, err
	}
	body, err := encodeProxyRewriteResponseBody(rewrite(raw), encodings, headers)
	if err != nil {
		return nil, err
	}
	return bytesResponse(res.StatusCode, body, headers), nil
}

func readProxyRewriteResponseBody(res *http.Response) ([]byte, []string, error) {
	if res == nil || res.Body == nil {
		return nil, nil, nil
	}
	if res.Uncompressed {
		raw, err := readProxyRewriteBody(res.Body)
		return raw, nil, err
	}
	encodings := responseContentEncodings(res.Header.Get("Content-Encoding"))
	if len(encodings) == 0 {
		raw, err := readProxyRewriteBody(res.Body)
		return raw, nil, err
	}
	encoded, err := readProxyRewriteBody(res.Body)
	if err != nil {
		return nil, nil, err
	}
	decoded, err := decodeProxyRewriteBody(encoded, encodings)
	return decoded, encodings, err
}

func responseContentEncodings(value string) []string {
	parts := strings.Split(value, ",")
	encodings := make([]string, 0, len(parts))
	for _, part := range parts {
		encoding := strings.ToLower(strings.TrimSpace(part))
		if encoding == "" || encoding == "identity" {
			continue
		}
		encodings = append(encodings, encoding)
	}
	return encodings
}

func decodeProxyRewriteBody(encoded []byte, encodings []string) ([]byte, error) {
	decoded := encoded
	for i := len(encodings) - 1; i >= 0; i-- {
		reader, err := proxyRewriteDecoder(decoded, encodings[i])
		if err != nil {
			return nil, err
		}
		decoded, err = readProxyRewriteBody(reader)
		_ = reader.Close()
		if err != nil {
			return nil, err
		}
	}
	return decoded, nil
}

func encodeProxyRewriteResponseBody(decoded []byte, encodings []string, headers http.Header) ([]byte, error) {
	encoded, err := encodeProxyRewriteBody(decoded, encodings)
	if err != nil {
		return nil, err
	}
	if len(encodings) == 0 {
		headers.Del("Content-Encoding")
	} else {
		headers.Set("Content-Encoding", strings.Join(encodings, ", "))
	}
	headers.Set("Content-Length", fmt.Sprintf("%d", len(encoded)))
	headers.Del("Content-MD5")
	return encoded, nil
}

func encodeProxyRewriteBody(decoded []byte, encodings []string) ([]byte, error) {
	encoded := decoded
	for _, encoding := range encodings {
		var buf bytes.Buffer
		writer, err := proxyRewriteEncoder(&buf, encoding)
		if err != nil {
			return nil, err
		}
		if _, err := writer.Write(encoded); err != nil {
			_ = writer.Close()
			return nil, err
		}
		if err := writer.Close(); err != nil {
			return nil, err
		}
		encoded = buf.Bytes()
	}
	return encoded, nil
}

func proxyRewriteDecoder(encoded []byte, encoding string) (io.ReadCloser, error) {
	switch encoding {
	case "br":
		return io.NopCloser(brotli.NewReader(bytes.NewReader(encoded))), nil
	case "zstd":
		reader, err := zstd.NewReader(bytes.NewReader(encoded))
		if err != nil {
			return nil, err
		}
		return zstdReadCloser{Decoder: reader}, nil
	case "gzip", "x-gzip":
		return gzip.NewReader(bytes.NewReader(encoded))
	case "deflate":
		if reader, err := zlib.NewReader(bytes.NewReader(encoded)); err == nil {
			return reader, nil
		}
		return flate.NewReader(bytes.NewReader(encoded)), nil
	default:
		return nil, fmt.Errorf("unsupported content encoding: %s", encoding)
	}
}

func proxyRewriteEncoder(dst io.Writer, encoding string) (io.WriteCloser, error) {
	switch encoding {
	case "br":
		return brotli.NewWriter(dst), nil
	case "zstd":
		return zstd.NewWriter(dst)
	case "gzip", "x-gzip":
		return gzip.NewWriter(dst), nil
	case "deflate":
		return zlib.NewWriter(dst), nil
	default:
		return nil, fmt.Errorf("unsupported content encoding: %s", encoding)
	}
}

type zstdReadCloser struct {
	*zstd.Decoder
}

func (r zstdReadCloser) Close() error {
	r.Decoder.Close()
	return nil
}

func (h *Handler) rewriteLocation(r *http.Request, location string, node storage.Node, parsed parsedRoute, base *url.URL, selfPrefix string) (string, bool, string) {
	origin := schemeHost(r)
	selfPrefixNoSlash := strings.TrimRight(selfPrefix, "/")
	if strings.HasPrefix(location, "/") {
		if location == selfPrefixNoSlash || strings.HasPrefix(location, selfPrefixNoSlash+"/") {
			return "", false, ""
		}
		return origin + selfPrefix + location, false, ""
	}
	loc, err := url.Parse(location)
	if err != nil {
		return "", false, ""
	}
	locHost := strings.ToLower(loc.Host)
	baseHost := strings.ToLower(base.Host)
	alreadyPrefixed := loc.Path == selfPrefixNoSlash || strings.HasPrefix(loc.Path, selfPrefixNoSlash+"/")
	if alreadyPrefixed {
		return "", false, ""
	}
	if locHost == baseHost {
		return origin + selfPrefix + loc.Path + queryAndHash(loc), false, ""
	}
	if !node.DirectExternal {
		return "", true, loc.String()
	}
	return loc.String(), false, ""
}

func (h *Handler) rewriteBodyLinks(ctx context.Context, text, requestURL string, currentNode storage.Node, currentName, currentKey string) string {
	if text == "" {
		return text
	}
	reqURL, err := url.Parse(requestURL)
	if err != nil {
		return text
	}
	origin := reqURL.Scheme + "://" + reqURL.Host
	selfPrefix := routePrefix(currentName, currentKey)
	if currentNode.DirectExternal {
		return text
	}
	curHosts := map[string]bool{}
	for _, target := range storage.SplitTargets(currentNode.Target) {
		if u, err := url.Parse(target); err == nil && u.Host != "" {
			curHosts[strings.ToLower(u.Host)] = true
		}
	}
	hostMap, _ := h.store.GetHostIndex(ctx, "admin")
	matches := uniqueStrings(bodyURLRE.FindAllString(text, -1))
	if len(matches) == 0 {
		return text
	}
	replacements := map[string]string{}
	for _, full := range matches {
		u, err := url.Parse(full)
		if err != nil {
			continue
		}
		if u.Scheme+"://"+u.Host == origin && (u.Path == selfPrefix || strings.HasPrefix(u.Path, selfPrefix+"/")) {
			continue
		}
		host := strings.ToLower(u.Host)
		if curHosts[host] {
			replacements[full] = origin + selfPrefix + u.Path + queryAndHash(u)
			continue
		}
		if match, ok := hostMap[host]; ok {
			replacements[full] = origin + routePrefix(match.Name, match.Secret) + u.Path + queryAndHash(u)
			continue
		}
		replacements[full] = h.signedRawLink(origin, selfPrefix, full)
	}
	out := text
	for from, to := range replacements {
		out = strings.ReplaceAll(out, from, to)
	}
	return out
}

func mediaSourceJSONRewriteStage(path string) string {
	p := normalizedEmbyAPIPath(path)
	if strings.Contains(p, "/playbackinfo") {
		return "playbackinfo-rewrite"
	}
	parts := strings.Split(strings.Trim(p, "/"), "/")
	if len(parts) == 4 && parts[0] == "users" && parts[2] == "items" && parts[1] != "" && parts[3] != "" {
		return "mediasource-url-rewrite"
	}
	return ""
}

func rewriteMediaSourceJSONURLs(raw []byte, origin, selfPrefix string, base *url.URL, directExternal bool, rawLink func(string, bool) string) ([]byte, bool) {
	if len(raw) == 0 || directExternal {
		return raw, false
	}
	var payload map[string]any
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	if err := dec.Decode(&payload); err != nil {
		return raw, false
	}
	sources, ok := payload["MediaSources"].([]any)
	if !ok {
		return raw, false
	}
	changed := false
	for _, source := range sources {
		item, ok := source.(map[string]any)
		if !ok {
			continue
		}
		headers, valid := item["RequiredHttpHeaders"].(map[string]any)
		noExtraHeaders := item["RequiredHttpHeaders"] == nil || (valid && len(headers) == 0)
		for _, key := range []string{"DirectStreamUrl", "TranscodingUrl", "StreamUrl"} {
			if value, ok := item[key].(string); ok {
				direct := key != "TranscodingUrl" && noExtraHeaders
				if rewritten := rewriteMediaSourceURL(value, origin, selfPrefix, base, direct, rawLink); rewritten != value {
					item[key] = rewritten
					changed = true
				}
			}
		}
	}
	if !changed {
		return raw, false
	}
	out, err := json.Marshal(payload)
	if err != nil {
		return raw, false
	}
	return out, true
}

func rewriteMediaSourceURL(raw, origin, selfPrefix string, base *url.URL, direct bool, rawLink func(string, bool) string) string {
	value := strings.TrimSpace(raw)
	if value == "" {
		return raw
	}
	if strings.HasPrefix(value, "/") {
		selfPrefixNoSlash := strings.TrimRight(selfPrefix, "/")
		if value == selfPrefixNoSlash || strings.HasPrefix(value, selfPrefixNoSlash+"/") {
			return raw
		}
		return raw
	}
	u, err := url.Parse(value)
	if err != nil || u.Scheme == "" || u.Host == "" {
		return raw
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return raw
	}
	selfPrefixNoSlash := strings.TrimRight(selfPrefix, "/")
	if u.Scheme+"://"+u.Host == origin && (u.Path == selfPrefixNoSlash || strings.HasPrefix(u.Path, selfPrefixNoSlash+"/")) {
		return u.Path + queryAndHash(u)
	}
	if base != nil && sameHost(value, base.String()) {
		return u.Path + queryAndHash(u)
	}
	if rawLink != nil {
		// Always keep the signed raw link absolute. Clients differ in how they
		// resolve a root-relative path against an Emby base URL that already has
		// a path (/node/emby): a bare "/__raw__" then becomes
		// "/node/emby/__raw__" and misses the raw route registered on the node.
		return rawLink(value, direct)
	}
	return "/__raw__/" + url.QueryEscape(value)
}

func rewriteSystemInfoAddresses(raw []byte, publicBase string) ([]byte, bool) {
	var payload map[string]any
	if err := json.Unmarshal(raw, &payload); err != nil {
		return raw, false
	}
	changed := false
	for key, value := range payload {
		if !isSystemInfoAddressKey(key) {
			continue
		}
		switch value.(type) {
		case string:
			payload[key] = publicBase
			changed = true
		case []any:
			payload[key] = []any{publicBase}
			changed = true
		}
	}
	if !changed {
		return raw, false
	}
	out, err := json.Marshal(payload)
	if err != nil {
		return raw, false
	}
	return out, true
}

func isSystemInfoAddressKey(key string) bool {
	switch strings.ToLower(key) {
	case "localaddress", "wanaddress", "remoteaddress", "publicaddress", "publicurl", "localaddresses", "wanaddresses", "remoteaddresses":
		return true
	default:
		return false
	}
}

func setImageCacheControl(headers http.Header, status int, cacheValue string) {
	if status == http.StatusNotModified || (status >= 200 && status < 300) {
		headers.Set("Cache-Control", cacheValue)
		return
	}
	headers.Set("Cache-Control", "no-store")
}

func isRedirectStatus(status int) bool {
	return status == http.StatusMovedPermanently || status == http.StatusFound || status == http.StatusSeeOther || status == http.StatusTemporaryRedirect || status == http.StatusPermanentRedirect
}

func playbackRedirectMode(r *http.Request, res *http.Response) string {
	if res == nil || !isRedirectStatus(res.StatusCode) {
		return "proxy"
	}
	location := strings.TrimSpace(res.Header.Get("Location"))
	if location == "" || (strings.HasPrefix(location, "/") && !strings.HasPrefix(location, "//")) {
		return "proxy"
	}
	u, err := url.Parse(location)
	if err != nil || u.Host == "" {
		return "proxy"
	}
	if strings.EqualFold(u.Host, r.Host) {
		return "proxy"
	}
	return "direct"
}

func cloneURL(u *url.URL) *url.URL {
	v := *u
	return &v
}

func authClientIP(h *Handler, r *http.Request) string {
	return auth.ClientIP(r, h.trustsProxy(r.Context()))
}

func queryAndHash(u *url.URL) string {
	out := ""
	if u.RawQuery != "" {
		out += "?" + u.RawQuery
	}
	if u.Fragment != "" {
		out += "#" + u.Fragment
	}
	return out
}

func uniqueStrings(values []string) []string {
	seen := map[string]bool{}
	out := []string{}
	for _, value := range values {
		if !seen[value] {
			seen[value] = true
			out = append(out, value)
		}
	}
	return out
}
