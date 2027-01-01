package proxy

import (
	"context"
	"io"
	"net/http"
	"net/url"
	"time"

	"embyproxy/internal/logging"
)

const (
	progressAsyncConcurrency = 32
	progressAsyncTimeout     = 20 * time.Second
	progressAsyncDrainLimit  = 64 << 10
)

type progressJob struct {
	id        string
	nodeName  string
	targetURL url.URL
	method    string
	headers   http.Header
	body      []byte
	client    *http.Client
	meta      apiSWRMeta
}

type progressSession struct {
	running bool
	pending *progressJob
	idle    chan struct{}
}

// forwardProgressAsync sends an already-accepted playback progress report to
// the upstream on a detached context. The client has received 204 and may
// close its connection; the forward still finishes, bounded by a timeout and a
// small concurrency budget. It mirrors the exact method, rewritten target URL,
// identity headers and body of the synchronous path.
//
// Reports of one play session are serialized. When the upstream is slow and
// reports queue up, only the newest pending position is kept: intermediate
// positions are coalesced away so a stale progress value is never sent after a
// newer one.
func (h *Handler) forwardProgressAsync(orderKey, id, nodeName string, targetURL *url.URL, method string, headers http.Header, body []byte, metas ...apiSWRMeta) {
	if h == nil || targetURL == nil || h.playbackActionClient == nil || h.progressAsyncSem == nil {
		return
	}
	var meta apiSWRMeta
	if len(metas) > 0 {
		meta = metas[0]
	} else {
		meta = apiSWRMetaForRequest(&http.Request{Method: method, URL: targetURL, Header: headers}, nodeName, targetURL.Path)
	}
	job := &progressJob{
		id:        id,
		nodeName:  nodeName,
		targetURL: *targetURL,
		method:    method,
		headers:   cloneHeader(headers),
		body:      append([]byte(nil), body...),
		client:    h.playbackActionClient,
		meta:      meta,
	}
	h.progressAsyncWG.Add(1)
	h.progressQueueMu.Lock()
	if h.progressQueues == nil {
		h.progressQueues = map[string]*progressSession{}
	}
	session := h.progressQueues[orderKey]
	if session == nil {
		session = &progressSession{idle: make(chan struct{})}
		h.progressQueues[orderKey] = session
	}
	if session.running {
		superseded := session.pending
		session.pending = job
		h.progressQueueMu.Unlock()
		if superseded != nil {
			// This report never reaches upstream: the newer one replaces it.
			h.progressAsyncWG.Done()
			h.log.Debug("proxy", "progress async report coalesced", map[string]any{
				"event": "progressAsyncCoalesced", "id": superseded.id, "supersededBy": id, "node": nodeName,
			})
		}
		return
	}
	session.running = true
	h.progressQueueMu.Unlock()
	go h.runProgressSession(orderKey, session, job)
}

func (h *Handler) runProgressSession(key string, session *progressSession, job *progressJob) {
	for job != nil {
		h.forwardProgressJob(job)
		h.progressAsyncWG.Done()
		h.progressQueueMu.Lock()
		next := session.pending
		session.pending = nil
		if next == nil {
			session.running = false
			if session.idle != nil {
				close(session.idle)
				session.idle = nil
			}
			if h.progressQueues[key] == session {
				delete(h.progressQueues, key)
			}
			h.progressQueueMu.Unlock()
			return
		}
		h.progressQueueMu.Unlock()
		job = next
	}
}

// waitProgressSession blocks a synchronous lifecycle request (Sessions/Playing
// start, Stopped) until every already-accepted async progress report of that
// play session has finished forwarding. Without this barrier a slow progress
// could reach upstream after the stop and resurrect a closed playback state.
func (h *Handler) waitProgressSession(ctx context.Context, key string) error {
	if h == nil || key == "" {
		return nil
	}
	for {
		h.progressQueueMu.Lock()
		session := h.progressQueues[key]
		var idle chan struct{}
		if session != nil {
			idle = session.idle
		}
		h.progressQueueMu.Unlock()
		if session == nil || idle == nil {
			return nil
		}
		select {
		case <-idle:
			// A new report may have been enqueued between the idle close and
			// this loop iteration; check again until the session is absent.
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

func (h *Handler) forwardProgressJob(job *progressJob) {
	ctx, cancel := context.WithTimeout(context.Background(), progressAsyncTimeout)
	defer cancel()
	select {
	case h.progressAsyncSem <- struct{}{}:
		defer func() { <-h.progressAsyncSem }()
	default:
		h.log.Warn("proxy", "progress async forward dropped: worker budget full", map[string]any{
			"event": "progressAsyncDropped", "id": job.id, "node": job.nodeName, "target": logging.FormatTarget(job.targetURL.String()),
		})
		return
	}
	started := time.Now()
	res, err := h.doFetch(ctx, job.client, &job.targetURL, job.method, job.headers, job.body)
	if err != nil {
		h.log.Warn("proxy", "progress async forward failed", map[string]any{
			"event": "progressAsyncFailed", "id": job.id, "node": job.nodeName,
			"target": logging.FormatTarget(job.targetURL.String()), "elapsed": time.Since(started).Milliseconds(), "error": err.Error(),
		})
		return
	}
	_, drainErr := io.Copy(io.Discard, io.LimitReader(res.Body, progressAsyncDrainLimit))
	closeErr := res.Body.Close()
	if res.StatusCode >= http.StatusOK && res.StatusCode < http.StatusMultipleChoices {
		// The cache was invalidated at acceptance (so a GET cannot keep serving
		// a pre-progress entry). Invalidate once more after the upstream has
		// actually applied the report: a list fetched during the async window
		// may have cached the old upstream state under the new epoch.
		h.invalidateSWRForMeta(job.meta, job.method, job.targetURL.Path)
	}
	fields := map[string]any{
		"event": "progressAsyncForwarded", "id": job.id, "node": job.nodeName,
		"target": logging.FormatTarget(job.targetURL.String()), "status": res.StatusCode, "elapsed": time.Since(started).Milliseconds(),
	}
	if drainErr != nil {
		fields["drainError"] = drainErr.Error()
	}
	if closeErr != nil {
		fields["closeError"] = closeErr.Error()
	}
	if res.StatusCode >= http.StatusBadRequest || drainErr != nil || closeErr != nil {
		h.log.Warn("proxy", "progress async upstream rejected", fields)
		return
	}
	h.log.Debug("proxy", "progress forwarded asynchronously", fields)
}
