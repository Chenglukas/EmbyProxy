package proxy

import (
	"bufio"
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
)

// spliceSupported (declared per platform) is the compile-time gate: on Windows
// and macOS the whole path is dead code instead of a runtime failure that would
// already have hijacked the connection before discovering it cannot splice.

// transportReadBuffer mirrors upstreamReadBufferSize: reads of at least this size
// against an empty transport buffer go straight to the socket, so it is also the
// slice size drainPrefix uses to keep that buffer empty.
const transportReadBuffer = upstreamReadBufferSize

// spliceDrainSize is how much of the body is moved in user space before the kernel
// pump takes over. It must be at least one whole transport buffer: the drain ends
// with an empty transport buffer only if every read it issued asked for a full one,
// and a body offset that matches the socket is what the pump depends on.
const spliceDrainSize = transportReadBuffer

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

// drainPrefix pulls the first spliceDrainSize bytes of the body out of the transport
// and leaves its read buffer empty, so the pump that takes over the socket continues
// exactly where this left off.
//
// The one rule that makes that true: every read asks for a whole transport buffer.
// A bufio.Reader with len(p) >= len(buf) reads straight from the socket and parks
// nothing; a smaller request fills the buffer and returns only the part asked for,
// leaving the rest - bytes the socket no longer holds - parked and about to be
// skipped by the pump. Measured on Linux: a drain that ended on a short request left
// 3961 and 65401 bytes behind on the 5 MiB and 8 MiB splice tests, i.e. a silent gap
// in the client stream with the total length still correct.
//
// buf therefore has to be transportReadBuffer larger than the target, because a full
// read can overshoot it by up to one buffer. The overshoot is returned as part of the
// prefix and written to the client, which is why the prefix length is not fixed.
func drainPrefix(body io.Reader, buf []byte) (int, error) {
	var total int
	for total < spliceDrainSize {
		end := total + transportReadBuffer
		if end > len(buf) {
			end = len(buf)
		}
		if end <= total {
			break
		}
		n, err := body.Read(buf[total:end])
		total += n
		if err != nil {
			if errors.Is(err, io.EOF) {
				return total, nil
			}
			return total, err
		}
		if n == 0 {
			return total, nil
		}
	}
	return total, nil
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

	// Pull whatever net/http already buffered for the body. A read of exactly the
	// transport buffer size empties that buffer, so the socket afterwards holds
	// only unspliced bytes.
	// One transport buffer of slack: drainPrefix reads in full-buffer slices, so the
	// last read can overshoot the target by up to that much and still be kept.
	prefix := make([]byte, spliceDrainSize+transportReadBuffer)

	n, prefixErr := drainPrefix(res.Body, prefix)
	if n <= 0 {
		return bailSplice("empty-prefix")
	}
	if prefixErr != nil && !errors.Is(prefixErr, io.EOF) {
		// Recorded only: the bytes already drained are kept, and the pump is about
		// to fail on its own read and hand the tail to the ranged resume.
		spliceTracef("spliceStage prefixErr=%v prefix=%d", prefixErr, n)
	}
	// A short read that also carried an error (upstream reset while the first
	// bytes were being pulled) must not fall back: those n bytes are already out
	// of the body, so the buffered path would restart at offset n and shift the
	// whole stream. Carry on instead - the splice read error triggers the ranged
	// resume, which starts exactly after the bytes already delivered.
	prefix = prefix[:n]

	hijacker := w.(http.Hijacker)
	clientConn, rw, err := hijacker.Hijack()
	if err != nil {
		return bailSplice("hijack")
	}
	// From here the connection is ours: a failure can only close it, never fall
	// back to net/http.
	clientTCP := unwrapTCPConn(clientConn)
	header := w.Header()
	copyResponseHeaders(header, res.Header, res.Uncompressed)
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
	if writeErr == nil && clientTCP != nil {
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
	if writeErr != nil && !errors.Is(writeErr, io.EOF) && !errors.Is(writeErr, errSpliceWriteStall) && clientTCP != nil && res.ContentLength > stats.writeBytes {
		// Upstream stalled mid-stream: keep the same client socket and fetch the
		// missing tail in user space, which preserves transparent resume.
		var resumed int64
		resumed, tailErr = h.spliceResumeTail(clientTCP, res, stats.writeBytes, res.ContentLength)
		stats.readBytes += resumed
		stats.writeBytes += resumed
		SetAccessLogField(requestContext(r), "streamCopyMode", "splice+resume")
	}
	_ = clientConn.Close()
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
	return stats, true
}

// spliceResumeTail repairs a spliced stream that lost its upstream connection:
// it re-requests the missing byte range and writes it straight to the same client
// socket. Byte accounting is exact, so the client still sees one coherent body.
func (h *Handler) spliceResumeTail(client *net.TCPConn, res *http.Response, sent, total int64) (int64, error) {
	if client == nil || res == nil || sent >= total || streamResumeMaxAttempts < 1 {
		return 0, nil
	}
	base := res.Request
	upstream := upstreamClientForResponse(res)
	if base == nil || base.URL == nil || upstream == nil {
		return 0, nil
	}
	pool := streamPoolFor(bodyCopyBufferSize)
	buf := pool.get()
	defer pool.put(buf)

	var resumed int64
	var lastErr error
	for attempt := 0; attempt < streamResumeMaxAttempts && sent+resumed < total; attempt++ {
		offset := sent + resumed
		spliceTracef("spliceResume offset=%d total=%d", offset, total)
		req := base.Clone(context.Background())
		req.Header = base.Header.Clone()
		req.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", offset, total-1))
		resp, err := upstream.Do(req)
		if err != nil {
			lastErr = err
			continue
		}
		if resp.StatusCode != http.StatusPartialContent && resp.StatusCode != http.StatusOK {
			_ = resp.Body.Close()
			lastErr = fmt.Errorf("resume status %d", resp.StatusCode)
			continue
		}
		_ = client.SetWriteDeadline(time.Now().Add(proxyConnIdleTimeout))
		copied, copyErr := io.CopyBuffer(client, io.LimitReader(resp.Body, total-offset), buf)
		resumed += copied
		_ = resp.Body.Close()
		if copyErr != nil {
			lastErr = copyErr
			_ = client.SetWriteDeadline(time.Time{})
			break
		}
		_ = client.SetWriteDeadline(time.Time{})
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
