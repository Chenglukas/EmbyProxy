package proxy

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptrace"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// Zero-copy delivery for media bytes.
//
// The pipelined copy in copy.go still crosses the user/kernel boundary twice per
// byte: read(2) copies the payload into a Go buffer, write(2) copies it back out.
// At gigabit-per-second rates that is the dominant per-stream CPU cost, and it is
// what caps how many concurrent viewers one core can carry.
//
// Linux can move the same bytes inside the kernel (splice(2) socket -> pipe ->
// socket) with no userspace copy at all. This file takes that path when it is
// provably safe:
//
//   - both legs are plain TCP: a TLS leg has to be decrypted in userspace, so
//     there is nothing to splice;
//   - the client connection can be hijacked, because net/http would otherwise
//     still own the socket and its accounting;
//   - the body length is known and no Range restart is pending, so the exact
//     byte count can be handed to splice and the connection closed afterwards;
//   - the transport's read buffer is drained first -- the first read pulls
//     whatever net/http already buffered, and it is written out before splicing
//     so no body byte is skipped.
//
// Everything else keeps using the pipelined copy: correctness first, speed
// second. A failed splice closes only the hijacked connection it owns; it never
// corrupts a response that is already on the wire.

// spliceEnabled reports whether the zero-copy path may be attempted.
//
// It is opt-in (PROXY_SPLICE=on) and that default is deliberate: splice(2) cannot
// move a receive skb that a previous read already consumed partly, and kernels
// differ in what they do with the remainder. The stock 6.6 kernel copies it; the
// WSL2 patchset drops it, which shows up as a silent ~61 KiB hole in the stream
// (reproducible with the splice tests, see TestSpliceStreamDeliversExactBytes).
// A GPU-fast path that can corrupt a byte is worth less than a slower one that
// cannot, so the pipelined copy stays default; the pump is kept for deployments
// that validate it on their own kernel.
func spliceEnabled() bool {
	switch strings.ToLower(strings.TrimSpace(os.Getenv("PROXY_SPLICE"))) {
	case "on", "1", "true", "yes", "experimental":
		return true
	default:
		return false
	}
}

// Splice failure modes, declared here so the platform files and the response path
// agree on them: a silent upstream is repairable with a ranged re-request, a
// client that stopped reading is not.
var (
	errSpliceIdle       = errors.New("splice read idle")
	errSpliceWriteStall = errors.New("splice write stall")
	// errSpliceClientWrite marks a failure on the downstream (client) socket.
	// Such a stream must never trigger an upstream ranged retry: the client is
	// gone or stopped reading, and re-fetching the tail is wasted work.
	errSpliceClientWrite = errors.New("splice client write failed")
)

// spliceSupported (declared per platform) is the compile-time gate: on Windows
// and macOS the whole path is dead code instead of a runtime failure that would
// already have hijacked the connection before discovering it cannot splice.

// One full-sized Read empties bufio or reads directly from the socket.
// Waiting to fill the slice would delay a short initial packet.
const spliceDrainSize = upstreamReadBufferSize

// spliceMinBodyDefault is the smallest body worth hijacking the connection for:
// below it the user-space path is already faster than the setup cost, and
// JSON/image responses keep their audited write path. The old hard-coded 4 MiB
// floor skipped the very common 1–4 MiB episode range, so the default is now
// 256 KiB and the threshold is configurable (SystemConfig.SpliceMinBodyKB);
// 0 disables it and lets every response try.
const spliceMinBodyDefault = 256 << 10

// spliceMinBodyKBMax caps the configured threshold at 1 GiB.
const spliceMinBodyKBMax = 1 << 20

// spliceMinBody resolves the configured threshold for one response.
func (h *Handler) spliceMinBody(r *http.Request) int64 {
	if h == nil {
		return spliceMinBodyDefault
	}
	ctx := context.Background()
	if r != nil {
		ctx = r.Context()
	}
	kb := h.systemConfig(ctx).SpliceMinBodyKB
	if kb < 0 {
		kb = 0
	}
	if kb > spliceMinBodyKBMax {
		kb = spliceMinBodyKBMax
	}
	return int64(kb) << 10
}

// The pump hands nothing back to net/http: once it has moved bytes off the socket,
// res.Body's own offset no longer describes that socket, so reading the tail through
// it re-delivers a block the client already has. Every byte after the drained prefix
// therefore comes from the pump, and a stalled upstream is repaired by re-requesting
// the missing range (spliceResumeTail) rather than by resuming the body reader.

// Preserve the attempt's cancellation hook when falling back after a read.
func replaySplicePrefix(res *http.Response, prefix []byte) {
	body := &res.Body
	if b, ok := res.Body.(*cancelOnCloseBody); ok {
		body = &b.ReadCloser
	}
	*body = struct {
		io.Reader
		io.Closer
	}{io.MultiReader(bytes.NewReader(prefix), *body), *body}
}

// spliceChunkSize bounds one splice(2) call; the kernel moves at most a pipe
// buffer per call anyway, so a few MiB is plenty and keeps progress reporting
// responsive.
const spliceChunkSize = 1 << 20

// Counters for the zero-copy path: how many streams went through splice and how
// many bytes never entered user space. Exposed through the admin runtime report.
var (
	spliceTotal atomic.Int64
	spliceBytes atomic.Int64
)

type upstreamConnKey struct{}

// upstreamConnHolder carries the connection net/http picked for the upstream
// request so the response path can splice from that very socket.
type upstreamConnHolder struct {
	mu   sync.Mutex
	conn net.Conn
}

func (h *upstreamConnHolder) record(conn net.Conn) {
	if conn == nil {
		return
	}
	h.mu.Lock()
	h.conn = conn
	h.mu.Unlock()
}

func (h *upstreamConnHolder) current() net.Conn {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.conn
}

// withUpstreamConnTrace records the upstream connection for later slicing. It is
// only attached when the zero-copy path is enabled, so the JSON/API requests pay
// nothing for a feature they cannot use.
func withUpstreamConnTrace(ctx context.Context) (context.Context, bool) {
	if !spliceEnabled() || ctx == nil {
		return ctx, false
	}
	holder := &upstreamConnHolder{}
	ctx = httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{
		GotConn: func(info httptrace.GotConnInfo) { holder.record(info.Conn) },
	})
	return context.WithValue(ctx, upstreamConnKey{}, holder), true
}

// upstreamConnHolderFromContext exposes the holder so a context swap can carry it
// over: handleFetchForTarget rebuilds the request context for resume tracking and
// would otherwise drop the connection the trace recorded.
func upstreamConnHolderFromContext(ctx context.Context) *upstreamConnHolder {
	if ctx == nil {
		return nil
	}
	holder, _ := ctx.Value(upstreamConnKey{}).(*upstreamConnHolder)
	return holder
}

func upstreamConnFromContext(ctx context.Context) net.Conn {
	if ctx == nil {
		return nil
	}
	if holder, ok := ctx.Value(upstreamConnKey{}).(*upstreamConnHolder); ok {
		return holder.current()
	}
	return nil
}

// unwrapTCPConn digs the *net.TCPConn out of whatever wrappers the dialer and the
// transport put around it (idle-deadline wrapper, TLS).
func unwrapTCPConn(conn net.Conn) *net.TCPConn {
	for i := 0; i < 4 && conn != nil; i++ {
		if tcp, ok := conn.(*net.TCPConn); ok {
			return tcp
		}
		switch c := conn.(type) {
		case *idleTimeoutConn:
			conn = c.Conn
		case interface{ Unwrap() net.Conn }:
			conn = c.Unwrap()
		case interface{ NetConn() net.Conn }:
			conn = c.NetConn()
		default:
			return nil
		}
	}
	return nil
}

var hopByHopHeaders = []string{
	"Connection", "Keep-Alive", "Proxy-Authenticate", "Proxy-Authorization",
	"Te", "Trailer", "Transfer-Encoding", "Upgrade",
}

// spliceBails counts why the kernel path was skipped, keyed by reason. It is
// cheap (a sync.Map read after the first hit) and makes "why is splice not on?"
// a question with an answer instead of a guess.
var spliceBails sync.Map // string -> *atomic.Int64

func bailSplice(reason string) (bodyCopyStats, bool) {
	counter, ok := spliceBails.Load(reason)
	if !ok {
		fresh := new(atomic.Int64)
		counter, _ = spliceBails.LoadOrStore(reason, fresh)
	}
	counter.(*atomic.Int64).Add(1)
	return bodyCopyStats{}, false
}

// SpliceMode reports whether this build and configuration can move stream bytes
// inside the kernel. The admin console shows it so an operator can tell a slow
// deployment with splice from one that silently fell back to copying.
func SpliceMode() bool { return spliceSupported && spliceEnabled() }

// SpliceSupported reports whether this build can splice at all, independent of the
// opt-in switch.
func SpliceSupported() bool { return spliceSupported }

// SpliceStats reports how many streams used the zero-copy path and how many bytes
// never entered user space.
func SpliceStats() (streams int64, bytes int64) {
	return spliceTotal.Load(), spliceBytes.Load()
}

// SpliceBailReasons reports the skip counters (reason -> count).
func SpliceBailReasons() map[string]int64 {
	out := map[string]int64{}
	spliceBails.Range(func(key, value any) bool {
		out[key.(string)] = value.(*atomic.Int64).Load()
		return true
	})
	return out
}

// trySpliceResponse delivers the response body with splice(2) and reports whether
// it took over. When it returns false nothing has been written, so the caller's
// normal path is still valid.
func (h *Handler) trySpliceResponse(w http.ResponseWriter, r *http.Request, res *http.Response, canResume bool) (bodyCopyStats, bool) {
	if !spliceSupported {
		return bailSplice("unsupported")
	}
	if !spliceEnabled() || res == nil || r == nil {
		return bailSplice("disabled")
	}
	// A client that asked for a byte range needs the resumable user-space path:
	// the splice pump cannot re-open the stream at an arbitrary offset. A plain
	// 200 can splice, because a stall is repaired in user space afterwards (see
	// spliceResumeTail) instead of by handing the client a new response.
	if res.StatusCode == http.StatusPartialContent || strings.TrimSpace(r.Header.Get("Range")) != "" {
		return bailSplice("client-range")
	}
	if debugDrainUpstream || debugSynthWrite {
		return bailSplice("debug-copy")
	}
	if r.Method != http.MethodGet {
		return bailSplice("method")
	}
	if !isPlaybackBody(r, res) {
		return bailSplice("non-media")
	}
	if r.TLS != nil || res.TLS != nil {
		return bailSplice("tls")
	}
	if res.Uncompressed {
		return bailSplice("decompressed")
	}
	if res.StatusCode != http.StatusOK {
		return bailSplice("status")
	}
	if len(res.TransferEncoding) > 0 {
		return bailSplice("chunked")
	}
	if res.ContentLength <= 0 {
		return bailSplice("no-length")
	}
	if res.Header.Get("Content-Encoding") != "" || res.Body == nil {
		return bailSplice("encoded")
	}
	if _, ok := w.(http.Hijacker); !ok {
		return bailSplice("no-hijacker")
	}
	if res.Request == nil {
		return bailSplice("no-response-request")
	}
	recorded := upstreamConnFromContext(res.Request.Context())
	if recorded == nil {
		return bailSplice("no-trace")
	}
	upConn := unwrapTCPConn(recorded)
	if upConn == nil {
		return bailSplice("upstream-not-tcp")
	}

	if minBody := h.spliceMinBody(r); minBody > 0 && res.ContentLength < minBody {
		return bailSplice("small-body")
	}

	prefix := make([]byte, spliceDrainSize)
	n, prefixErr := res.Body.Read(prefix)
	if n <= 0 {
		return bailSplice("empty-prefix")
	}
	prefix = prefix[:n]
	if prefixErr != nil || int64(n) >= res.ContentLength {
		replaySplicePrefix(res, prefix)
		return bailSplice("prefix-only")
	}

	hijacker := w.(http.Hijacker)
	clientConn, rw, err := hijacker.Hijack()
	if err != nil {
		replaySplicePrefix(res, prefix)
		return bailSplice("hijack")
	}
	// From here the connection is ours: a failure can only close it, never fall
	// back to net/http.
	defer clientConn.Close()
	clientTCP := unwrapTCPConn(clientConn)
	header := w.Header()
	copyResponseHeaders(header, res.Header, res.Uncompressed)
	header.Set("X-Accel-Buffering", "no")
	header.Del("Content-Length")
	header.Set("Content-Length", strconv.FormatInt(res.ContentLength, 10))
	for _, key := range hopByHopHeaders {
		header.Del(key)
	}
	header.Set("Connection", "close")
	if header.Get("Date") == "" {
		header.Set("Date", time.Now().UTC().Format(http.TimeFormat))
	}

	stats := bodyCopyStats{}
	started := time.Now()
	writeErr := writeSplicedHead(rw.Writer, res.StatusCode, header, prefix)
	if writeErr != nil {
		return stats, true
	}
	if clientTCP == nil {
		copied, copyErr := io.CopyN(clientConn, res.Body, res.ContentLength-int64(n))
		stats := bodyCopyStats{readBytes: int64(n) + copied, writeBytes: int64(n) + copied}
		if copyErr != nil {
			SetAccessLogField(requestContext(r), "spliceCopyError", copyErr.Error())
			if h.log != nil {
				h.log.Warn("copy", "splice fallback copy failed", map[string]any{
					"event": "spliceFailed", "uri": r.URL.Path, "bytes": stats.writeBytes,
					"error": copyErr.Error(), "total": res.ContentLength,
				})
			}
		}
		setSpliceSummaryFields(r, started, stats)
		return stats, true
	}
	{
		SetAccessLogField(requestContext(r), "streamCopyMode", "splice")
		remaining := res.ContentLength - int64(len(prefix))
		var moved int64
		moved, writeErr = h.spliceBody(clientTCP, upConn, remaining)
		spliceTracef("spliceStage prefix=%d bulk=%d moved=%d err=%v", len(prefix), remaining, moved, writeErr)
		stats.readBytes = int64(len(prefix)) + moved
		stats.writeBytes = stats.readBytes
		spliceTotal.Add(1)
		spliceBytes.Add(stats.readBytes)
		if debugCopyProfile && h.log != nil {
			h.log.Info("copy", "splice profile", map[string]any{
				"event":  "spliceProfile",
				"uri":    r.URL.Path,
				"bytes":  stats.readBytes,
				"wallMs": time.Since(started).Milliseconds(),
			})
		}
	}
	var tailErr error
	if writeErr != nil && !errors.Is(writeErr, errSpliceWriteStall) && !errors.Is(writeErr, errSpliceClientWrite) && res.ContentLength > stats.writeBytes {
		// Release the failed connection before acquiring another pool slot.
		closeResponseBody(res)
		// Upstream stalled mid-stream: keep the same client socket and fetch the
		// missing tail in user space, which preserves transparent resume.
		var resumed int64
		resumed, tailErr = h.spliceResumeTail(clientTCP, res, stats.writeBytes, res.ContentLength)
		stats.readBytes += resumed
		stats.writeBytes += resumed
		SetAccessLogField(requestContext(r), "streamCopyMode", "splice+resume")
		writeErr = tailErr
	}
	if tailErr != nil && h.log != nil {
		h.log.Warn("copy", "splice resume failed", map[string]any{
			"event": "spliceResumeFailed",
			"uri":   r.URL.Path,
			"bytes": stats.writeBytes,
			"error": tailErr.Error(),
			"total": res.ContentLength,
		})
	}
	if writeErr != nil && tailErr == nil && !errors.Is(writeErr, io.EOF) && h.log != nil {
		h.log.Warn("copy", "splice failed", map[string]any{
			"event": "spliceFailed",
			"uri":   r.URL.Path,
			"bytes": stats.writeBytes,
			"error": writeErr.Error(),
			"total": res.ContentLength,
		})
	}
	setSpliceSummaryFields(r, started, stats)
	return stats, true
}

func setSpliceSummaryFields(r *http.Request, started time.Time, stats bodyCopyStats) {
	if r == nil {
		return
	}
	ctx := r.Context()
	elapsed := time.Since(started)
	if elapsed < 0 {
		elapsed = 0
	}
	SetAccessLogField(ctx, "copyMs", elapsed.Milliseconds())
	if elapsed > 0 && stats.writeBytes > 0 {
		SetAccessLogField(ctx, "throughputBps", stats.writeBytes*int64(time.Second)/int64(elapsed))
	}
}

// CopyBuffer returns either side's error. Only an upstream failure is retryable.
type spliceTailWriter struct {
	out idleTimeoutConn
	err error
}

func (w *spliceTailWriter) Write(p []byte) (int, error) {
	n, err := w.out.Write(p)
	if err == nil && n != len(p) {
		err = io.ErrShortWrite
	}
	w.err = err
	return n, err
}

// spliceResumeTail repairs a spliced stream that lost its upstream connection:
// it re-requests the missing byte range and writes it straight to the same client
// socket. Byte accounting is exact, so the client still sees one coherent body.
func (h *Handler) spliceResumeTail(client *net.TCPConn, res *http.Response, sent, total int64) (int64, error) {
	if client == nil || res == nil || sent >= total || streamResumeMaxFailures < 1 {
		return 0, nil
	}
	base := res.Request
	upstream := upstreamClientForResponse(res)
	if base == nil || base.URL == nil || upstream == nil {
		return 0, errors.New("missing splice resume source")
	}
	validator, valid := newStreamResumeValidator(res.Header)
	if !valid && (res.Header.Get("ETag") != "" || res.Header.Get("Last-Modified") != "") {
		return 0, errors.New("unusable splice validator")
	}
	plan := streamResumePlan{rangeEnd: total - 1, resourceSize: total, validator: validator}
	pool := streamPoolFor(bodyCopyBufferSize)
	buf := pool.get()
	defer pool.put(buf)

	var resumed int64
	var lastErr error
	failures := 0
	for sent+resumed < total && failures < streamResumeMaxFailures {
		offset := sent + resumed
		spliceTracef("spliceResume offset=%d total=%d", offset, total)
		req, err := newStreamResumeRequest(base, plan, offset)
		if err != nil {
			return resumed, err
		}
		resp, err := upstream.Do(req)
		if err != nil {
			lastErr = err
			failures++
			if failures < streamResumeMaxFailures && !waitStreamResumeRetry(base, failures) {
				return resumed, err
			}
			continue
		}
		if err := validateResumeSpan(resp, plan, offset); err != nil {
			_ = resp.Body.Close()
			return resumed, err
		}
		// Refresh the deadline on each write, not once for a multi-GB tail.
		out := &spliceTailWriter{out: idleTimeoutConn{Conn: client, timeout: proxyConnIdleTimeout}}
		copied, copyErr := io.CopyBuffer(out, io.LimitReader(resp.Body, total-offset), buf)
		resumed += copied
		_ = resp.Body.Close()
		_ = client.SetWriteDeadline(time.Time{})
		if out.err != nil {
			return resumed, out.err
		}
		if sent+resumed == total {
			return resumed, nil
		}
		if copied > 0 {
			failures = 0
		} else {
			failures++
		}
		lastErr = copyErr
		if failures > 0 && failures < streamResumeMaxFailures && !waitStreamResumeRetry(base, failures) {
			if lastErr == nil {
				lastErr = io.ErrUnexpectedEOF
			}
			return resumed, lastErr
		}
	}
	if sent+resumed < total && lastErr == nil {
		lastErr = io.ErrUnexpectedEOF
	}
	return resumed, lastErr
}

// writeSplicedHead writes a complete HTTP/1.1 response head plus the bytes that
// were already buffered above it.
func writeSplicedHead(bw *bufio.Writer, status int, header http.Header, prefix []byte) error {
	if bw == nil {
		return errors.New("no hijacked writer")
	}
	reason := http.StatusText(status)
	if reason == "" {
		reason = "OK"
	}
	if _, err := fmt.Fprintf(bw, "HTTP/1.1 %d %s\r\n", status, reason); err != nil {
		return err
	}
	for key, values := range header {
		for _, value := range values {
			if _, err := fmt.Fprintf(bw, "%s: %s\r\n", key, value); err != nil {
				return err
			}
		}
	}
	if _, err := bw.WriteString("\r\n"); err != nil {
		return err
	}
	if len(prefix) > 0 {
		if _, err := bw.Write(prefix); err != nil {
			return err
		}
	}
	return bw.Flush()
}

// spliceTraceOn is set from the environment once, so both build flavours can log
// through the same helper.
var spliceTraceOn = os.Getenv("PROXY_SPLICE_TRACE") != ""

// spliceTracef prints one diagnostic line per stream when PROXY_SPLICE_TRACE is
// set. It answers "did the kernel pump run, how big were its chunks, and where did
// the tail come from".
func spliceTracef(format string, args ...any) {
	if !spliceTraceOn {
		return
	}
	fmt.Fprintf(os.Stderr, "spliceTrace: "+format+"\n", args...)
}
