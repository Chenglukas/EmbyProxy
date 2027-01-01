package proxy

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"embyproxy/internal/storage"
)

const (
	// Keep the prefetch burst small: it runs in the background and must never
	// compete with the images the client is actually waiting for.
	imagePrefetchConcurrency = 2
	imagePrefetchMaxPerList  = 16
	imagePrefetchTimeout     = 25 * time.Second
	// Ask for a concrete rendered size so the cached entry records its variant.
	// A tag-only fetch would store VariantWidth=0 and could never be upgraded
	// when a client later asks for a larger poster. The width follows recently
	// observed Primary image requests; 720 is the safe cold-start default.
	imagePrefetchWidthDefault = 720
	imagePrefetchWidthMin     = 320
	imagePrefetchWidthMid     = 480
	imagePrefetchWidthMax     = 720
)

type imageWidthTracker struct {
	mu      sync.Mutex
	avg     float64
	samples int
}

func (t *imageWidthTracker) observe(width int) {
	if width <= 0 || width > 8192 {
		return
	}
	t.mu.Lock()
	if t.samples == 0 {
		t.avg = float64(width)
	} else {
		// EWMA: poster walls and detail headers differ, but recent demand should
		// dominate the prefetch size quickly.
		t.avg = t.avg*0.92 + float64(width)*0.08
	}
	if t.samples < 1000 {
		t.samples++
	}
	t.mu.Unlock()
}

func (t *imageWidthTracker) prefetchWidth() int {
	if raw := strings.TrimSpace(os.Getenv("PROXY_IMAGE_PREFETCH_WIDTH")); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil && n >= 160 && n <= 2160 {
			return n
		}
	}
	t.mu.Lock()
	avg, samples := t.avg, t.samples
	t.mu.Unlock()
	if samples < 3 {
		return imagePrefetchWidthDefault
	}
	switch {
	case avg <= 360:
		return imagePrefetchWidthMin
	case avg <= 560:
		return imagePrefetchWidthMid
	default:
		return imagePrefetchWidthMax
	}
}

type imagePrefetchCandidate struct {
	itemID string
	tag    string
}

// maybePrefetchImages inspects a successful Items-style JSON list and schedules
// background fetches for the Primary posters it references. The client body is
// returned unchanged (same bytes and encoding); parsing is only used to learn
// which posters the wall is about to request, so those requests hit the disk
// cache instead of each paying the upstream image latency.
func (h *Handler) maybePrefetchImages(ctx context.Context, r *http.Request, node storage.Node, parsed parsedRoute, targetURL *url.URL, outbound http.Header, res *http.Response) (*http.Response, error) {
	if h == nil || r == nil || res == nil || targetURL == nil || res.Body == nil || h.imagePrefetchSem == nil {
		return res, nil
	}
	if r.Method != http.MethodGet || res.StatusCode != http.StatusOK || !isImagePrefetchListPath(parsed.Path) {
		return res, nil
	}
	if !strings.Contains(strings.ToLower(res.Header.Get("Content-Type")), "application/json") {
		return res, nil
	}
	cache := h.ensureImageCache(ctx)
	if cache == nil {
		return res, nil
	}
	// A list is normally tens of KB. Do not buffer an unexpectedly huge body
	// just to look for posters; pass it through untouched in that case.
	if res.ContentLength > proxyRewriteBodyMaxBytes {
		return res, nil
	}
	originalBody := res.Body
	raw, err := io.ReadAll(io.LimitReader(originalBody, proxyRewriteBodyMaxBytes+1))
	if err != nil {
		return nil, err
	}
	if int64(len(raw)) > proxyRewriteBodyMaxBytes {
		// Unknown length (chunked) or a compressed response whose decoded form is
		// larger than the limit: keep the bytes already read and stream the rest
		// through untouched instead of turning a successful list into a 502.
		res.Body = &multiReadCloser{Reader: io.MultiReader(bytes.NewReader(raw), originalBody), Closer: originalBody}
		return res, nil
	}
	_ = originalBody.Close()
	res.Body = io.NopCloser(bytes.NewReader(raw))
	res.ContentLength = int64(len(raw))
	if res.Header.Get("Content-Length") != "" || res.Uncompressed {
		res.Header.Set("Content-Length", strconv.Itoa(len(raw)))
	}
	decoded := raw
	if !res.Uncompressed {
		if encodings := responseContentEncodings(res.Header.Get("Content-Encoding")); len(encodings) > 0 {
			if d, decodeErr := decodeProxyRewriteBody(raw, encodings); decodeErr == nil {
				decoded = d
			} else {
				// Oversized or unsupported encoded body: pass the original raw
				// response through without prefetch.
				return res, nil
			}
		}
	}
	candidates := parseImagePrefetchCandidates(decoded)
	if len(candidates) == 0 {
		return res, nil
	}
	headers := cloneHeader(outbound)
	deleteHeaders(headers,
		"Range", "If-Range", "If-None-Match", "If-Modified-Since", "If-Unmodified-Since",
		"Content-Length", "Content-Type", "Content-Encoding", "Accept-Encoding",
	)
	headers.Set("Accept", "image/*,*/*;q=0.8")
	if r.URL != nil && strings.TrimSpace(headers.Get("X-Emby-Token")) == "" && strings.TrimSpace(headers.Get("Authorization")) == "" {
		for _, name := range []string{"api_key", "ApiKey", "apiKey", "X-Emby-Token", "x-emby-token"} {
			if token := strings.TrimSpace(r.URL.Query().Get(name)); token != "" {
				// Non-impersonated nodes leave query auth in the inbound URL;
				// promote it for the synthesized image request so private
				// posters are not prefetched anonymously.
				headers.Set("X-Emby-Token", token)
				break
			}
		}
	}
	targetCopy := *targetURL
	prefix := embyResourcePrefix(targetCopy.Path)
	h.log.Debug("proxy", "image cache prefetch scheduled", map[string]any{
		"event": "imagePrefetchScheduled", "node": parsed.Name, "count": len(candidates),
	})
	h.scheduleImagePrefetch(node.Name, targetCopy.Scheme, targetCopy.Host, prefix, headers, candidates)
	return res, nil
}

func (h *Handler) scheduleImagePrefetch(nodeName, scheme, host, prefix string, headers http.Header, candidates []imagePrefetchCandidate) {
	h.lifecycleMu.Lock()
	parent := h.lifecycleCtx
	h.lifecycleMu.Unlock()
	if parent == nil {
		parent = context.Background()
	}
	if parent.Err() != nil {
		return
	}
	h.prefetchWG.Add(1)
	go func() {
		defer h.prefetchWG.Done()
		h.prefetchImages(parent, nodeName, scheme, host, prefix, headers, candidates)
	}()
}

// isImagePrefetchListPath matches Emby endpoints whose response is a list of
// items with poster metadata. Item detail (/users/{uid}/items/{id}) is not a
// list and is deliberately excluded.
func isImagePrefetchListPath(path string) bool {
	p := strings.TrimSuffix(normalizedEmbyAPIPath(path), "/")
	switch {
	case p == "/items", strings.HasSuffix(p, "/items"):
		return true
	case strings.HasSuffix(p, "/items/latest"), strings.HasSuffix(p, "/items/resume"):
		return true
	case strings.HasSuffix(p, "/episodes"), strings.HasSuffix(p, "/seasons"):
		return true
	case p == "/shows/nextup", strings.HasSuffix(p, "/shows/nextup"):
		return true
	default:
		return false
	}
}

func embyResourcePrefix(path string) string {
	lower := strings.ToLower(path)
	for _, marker := range []string{"/users/", "/items/", "/shows/", "/userviews", "/displaypreferences"} {
		if idx := strings.Index(lower, marker); idx >= 0 {
			return path[:idx]
		}
	}
	return ""
}

func parseImagePrefetchCandidates(raw []byte) []imagePrefetchCandidate {
	if len(raw) == 0 {
		return nil
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var root any
	if err := dec.Decode(&root); err != nil {
		return nil
	}
	var items []any
	switch value := root.(type) {
	case []any:
		items = value
	case map[string]any:
		items, _ = value["Items"].([]any)
	}
	if len(items) == 0 {
		return nil
	}
	out := make([]imagePrefetchCandidate, 0, imagePrefetchMaxPerList)
	seen := map[string]bool{}
	for _, entry := range items {
		item, ok := entry.(map[string]any)
		if !ok {
			continue
		}
		itemID := jsonScalarString(item["Id"])
		if itemID == "" {
			continue
		}
		imageID, tag := itemID, ""
		if tags, ok := item["ImageTags"].(map[string]any); ok {
			tag = jsonScalarString(tags["Primary"])
		}
		// Episodes and other child items often inherit their poster from the
		// parent or series; prefetch that poster when it is the one shown.
		if tag == "" {
			if parentID, parentTag := jsonScalarString(item["ParentPrimaryImageItemId"]), jsonScalarString(item["ParentPrimaryImageTag"]); parentID != "" && parentTag != "" {
				imageID, tag = parentID, parentTag
			}
		}
		if tag == "" {
			if seriesID, seriesTag := jsonScalarString(item["SeriesId"]), jsonScalarString(item["SeriesPrimaryImageTag"]); seriesID != "" && seriesTag != "" {
				imageID, tag = seriesID, seriesTag
			}
		}
		if tag == "" {
			continue
		}
		dedupe := imageID + "\x00" + tag
		if seen[dedupe] {
			continue
		}
		seen[dedupe] = true
		out = append(out, imagePrefetchCandidate{itemID: imageID, tag: tag})
		if len(out) >= imagePrefetchMaxPerList {
			break
		}
	}
	return out
}

func jsonScalarString(value any) string {
	switch v := value.(type) {
	case string:
		return strings.TrimSpace(v)
	case json.Number:
		return v.String()
	default:
		return ""
	}
}

func prefetchImageURL(target *url.URL, prefix string, candidate imagePrefetchCandidate, unifyVariants bool, width int) *url.URL {
	path := prefix + "/Items/" + candidate.itemID + "/Images/Primary"
	query := url.Values{}
	query.Set("tag", candidate.tag)
	if unifyVariants {
		if width <= 0 {
			width = imagePrefetchWidthDefault
		}
		query.Set("maxWidth", strconv.Itoa(width))
	}
	return &url.URL{Scheme: target.Scheme, Host: target.Host, Path: path, RawQuery: query.Encode()}
}

func (h *Handler) prefetchImages(parent context.Context, nodeName, scheme, host, prefix string, headers http.Header, candidates []imagePrefetchCandidate) {
	if parent == nil {
		parent = context.Background()
	}
	cache := h.ensureImageCache(parent)
	if cache == nil || h.imagePrefetchSem == nil {
		return
	}
	ctx, cancel := context.WithTimeout(parent, imagePrefetchTimeout)
	defer cancel()
	base := &url.URL{Scheme: scheme, Host: host}
	prefetchWidth := h.imageWidth.prefetchWidth()
	var wg sync.WaitGroup
	for _, candidate := range candidates {
		if ctx.Err() != nil {
			break
		}
		imageURL := prefetchImageURL(base, prefix, candidate, cache.opts.UnifyVariants, prefetchWidth)
		key := imageCacheKeyFor(nodeName, imageURL, cache.opts.UnifyVariants)
		if key == "" || cache.hasFresh(key) {
			continue
		}
		fill, leader := cache.beginFill(key)
		if !leader {
			continue
		}
		wg.Add(1)
		go func(imageURL *url.URL, key string, fill *imageCacheFill) {
			defer wg.Done()
			defer cache.finishFill(fill)
			select {
			case h.imagePrefetchSem <- struct{}{}:
				defer func() { <-h.imagePrefetchSem }()
			case <-ctx.Done():
				return
			}
			h.fetchPrefetchImage(ctx, cache, key, imageURL, headers, fill)
		}(imageURL, key, fill)
	}
	wg.Wait()
}

func (h *Handler) fetchPrefetchImage(ctx context.Context, cache *imageDiskCache, key string, imageURL *url.URL, headers http.Header, fill *imageCacheFill) {
	if cache.hasFresh(key) {
		// A real client request may have filled the entry between the scheduler
		// check and this worker obtaining a concurrency slot.
		return
	}
	reqHeaders := cloneHeader(headers)
	deleteHeaders(reqHeaders,
		"Range", "If-Range", "If-None-Match", "If-Modified-Since", "If-Unmodified-Since",
		"Content-Length", "Content-Type", "Content-Encoding", "Accept-Encoding",
	)
	reqHeaders.Set("Accept", "image/*,*/*;q=0.8")
	res, err := h.doFetch(ctx, h.imageFollowClient, imageURL, http.MethodGet, reqHeaders, nil)
	if err != nil {
		if ctx.Err() == nil {
			h.log.Debug("proxy", "image prefetch failed", map[string]any{"event": "imagePrefetchFailed", "image": imageURL.Path, "error": err.Error()})
		}
		return
	}
	fake := &http.Request{Method: http.MethodGet, URL: imageURL, Header: http.Header{}}
	if res.StatusCode == http.StatusOK && cache.wrapStoreFrom(imageCacheSourcePrefetch, fake, key, res, res.Header, func() { cache.finishFill(fill) }) {
		_, copyErr := io.Copy(io.Discard, res.Body)
		closeErr := res.Body.Close()
		if copyErr != nil || closeErr != nil {
			h.log.Debug("proxy", "image prefetch incomplete", map[string]any{"event": "imagePrefetchIncomplete", "image": imageURL.Path})
			return
		}
		h.log.Debug("proxy", "image prefetched", map[string]any{"event": "imagePrefetched", "image": imageURL.Path})
		return
	}
	// Background prefetch never writes negative entries: an unauthorized or
	// anonymous prefetch must not poison the shared poster cache for an
	// authenticated client that would have received the image.
	_, _ = io.Copy(io.Discard, io.LimitReader(res.Body, 64<<10))
	_ = res.Body.Close()
}
