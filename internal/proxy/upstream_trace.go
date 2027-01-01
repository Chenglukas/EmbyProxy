package proxy

import (
	"context"
	"crypto/tls"
	"net/http"
	"net/http/httptrace"
	"sync"
	"time"
)

type upstreamTraceKey struct{}

// upstreamTraceState accumulates network timing for every upstream fetch made
// while serving one inbound request. It is carried in the request context, so
// target retries, redirects and stream resume attempts add to the same totals.
type upstreamTraceState struct {
	mu         sync.Mutex
	attempts   int
	newConns   int
	dns        time.Duration
	connect    time.Duration
	tls        time.Duration
	write      time.Duration
	lastTTFB   time.Duration
	lastIdle   time.Duration
	lastReused bool
	lastAddr   string
	lastProto  string
	hasTLS     bool
	tlsVersion string
	tlsResumed bool
}

func withUpstreamTrace(ctx context.Context) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	if state, _ := ctx.Value(upstreamTraceKey{}).(*upstreamTraceState); state != nil {
		return ctx
	}
	return context.WithValue(ctx, upstreamTraceKey{}, &upstreamTraceState{})
}

func ensureUpstreamTrace(ctx context.Context) (context.Context, *upstreamTraceState) {
	if ctx == nil {
		ctx = context.Background()
	}
	if state, _ := ctx.Value(upstreamTraceKey{}).(*upstreamTraceState); state != nil {
		return ctx, state
	}
	state := &upstreamTraceState{}
	return context.WithValue(ctx, upstreamTraceKey{}, state), state
}

func (s *upstreamTraceState) publish(ctx context.Context) {
	if s == nil || ctx == nil {
		return
	}
	s.mu.Lock()
	fields := make(map[string]any, 12)
	if s.attempts > 0 {
		fields["upstreamAttempts"] = s.attempts
		fields["upstreamNewConns"] = s.newConns
		fields["connReused"] = s.lastReused
	}
	if s.dns > 0 {
		fields["dnsMs"] = s.dns.Milliseconds()
	}
	if s.connect > 0 {
		fields["connectMs"] = s.connect.Milliseconds()
	}
	if s.tls > 0 {
		fields["tlsMs"] = s.tls.Milliseconds()
	}
	if s.write > 0 {
		fields["reqWriteMs"] = s.write.Milliseconds()
	}
	if s.lastTTFB > 0 {
		fields["upstreamTTFBMs"] = s.lastTTFB.Milliseconds()
	}
	if s.lastIdle > 0 {
		fields["connIdleMs"] = s.lastIdle.Milliseconds()
	}
	if s.lastAddr != "" {
		fields["upstreamAddr"] = s.lastAddr
	}
	if s.lastProto != "" {
		fields["upstreamProto"] = s.lastProto
	}
	if s.hasTLS {
		fields["tlsVersion"] = s.tlsVersion
		fields["tlsResumed"] = s.tlsResumed
	}
	s.mu.Unlock()
	for key, value := range fields {
		SetAccessLogField(ctx, key, value)
	}
}

func (s *upstreamTraceState) beginAttempt(ctx context.Context) {
	if s == nil {
		return
	}
	s.mu.Lock()
	s.attempts++
	s.lastTTFB = 0
	s.lastIdle = 0
	s.lastReused = false
	s.lastAddr = ""
	s.lastProto = ""
	s.hasTLS = false
	s.tlsVersion = ""
	s.tlsResumed = false
	s.mu.Unlock()
	for _, key := range []string{
		"connIdleMs", "upstreamTTFBMs", "tlsVersion", "tlsResumed",
		"upstreamAddr", "upstreamProto",
	} {
		DeleteAccessLogField(ctx, key)
	}
	s.publish(ctx)
}

func (s *upstreamTraceState) recordResponse(ctx context.Context, res *http.Response) {
	if s == nil || res == nil {
		return
	}
	s.mu.Lock()
	s.lastProto = res.Proto
	if res.TLS != nil {
		s.hasTLS = true
		s.tlsVersion = tlsVersionString(res.TLS.Version)
		s.tlsResumed = res.TLS.DidResume
	}
	s.mu.Unlock()
	s.publish(ctx)
}

func tlsVersionString(version uint16) string {
	switch version {
	case tls.VersionTLS10:
		return "1.0"
	case tls.VersionTLS11:
		return "1.1"
	case tls.VersionTLS12:
		return "1.2"
	case tls.VersionTLS13:
		return "1.3"
	default:
		return "unknown"
	}
}

// withUpstreamAttemptTrace installs per-attempt httptrace hooks. Every
// completed phase is immediately folded into the request's access-log fields,
// so a failure before GotConn (DNS, TCP or TLS error) still leaves the timing
// that explains where the time went.
func withUpstreamAttemptTrace(ctx context.Context, state *upstreamTraceState, attemptStart time.Time) context.Context {
	if state == nil {
		return ctx
	}
	var localMu sync.Mutex
	var dnsStart, connectStart, tlsStart, writeStart time.Time
	nowFunc := time.Now
	trace := &httptrace.ClientTrace{
		DNSStart: func(httptrace.DNSStartInfo) {
			localMu.Lock()
			dnsStart = nowFunc()
			localMu.Unlock()
		},
		DNSDone: func(httptrace.DNSDoneInfo) {
			localMu.Lock()
			start := dnsStart
			dnsStart = time.Time{}
			localMu.Unlock()
			if !start.IsZero() {
				d := nowFunc().Sub(start)
				state.mu.Lock()
				state.dns += d
				state.mu.Unlock()
				state.publish(ctx)
			}
		},
		ConnectStart: func(_, _ string) {
			localMu.Lock()
			if connectStart.IsZero() {
				connectStart = nowFunc()
			}
			localMu.Unlock()
		},
		ConnectDone: func(_, _ string, _ error) {
			localMu.Lock()
			start := connectStart
			connectStart = time.Time{}
			localMu.Unlock()
			if !start.IsZero() {
				d := nowFunc().Sub(start)
				state.mu.Lock()
				state.connect += d
				state.mu.Unlock()
				state.publish(ctx)
			}
		},
		TLSHandshakeStart: func() {
			localMu.Lock()
			tlsStart = nowFunc()
			localMu.Unlock()
		},
		TLSHandshakeDone: func(_ tls.ConnectionState, _ error) {
			localMu.Lock()
			start := tlsStart
			tlsStart = time.Time{}
			localMu.Unlock()
			if !start.IsZero() {
				d := nowFunc().Sub(start)
				state.mu.Lock()
				state.tls += d
				state.mu.Unlock()
				state.publish(ctx)
			}
		},
		GotConn: func(info httptrace.GotConnInfo) {
			localMu.Lock()
			writeStart = nowFunc()
			localMu.Unlock()
			addr := ""
			if info.Conn != nil && info.Conn.RemoteAddr() != nil {
				addr = info.Conn.RemoteAddr().String()
			}
			state.mu.Lock()
			if !info.Reused {
				state.newConns++
			}
			state.lastReused = info.Reused
			state.lastIdle = 0
			if info.WasIdle && info.IdleTime > 0 {
				state.lastIdle = info.IdleTime
			}
			if addr != "" {
				state.lastAddr = addr
			}
			state.mu.Unlock()
			state.publish(ctx)
		},
		WroteRequest: func(httptrace.WroteRequestInfo) {
			localMu.Lock()
			start := writeStart
			writeStart = time.Time{}
			localMu.Unlock()
			if !start.IsZero() {
				d := nowFunc().Sub(start)
				state.mu.Lock()
				state.write += d
				state.mu.Unlock()
				state.publish(ctx)
			}
		},
		GotFirstResponseByte: func() {
			d := nowFunc().Sub(attemptStart)
			state.mu.Lock()
			state.lastTTFB = d
			state.mu.Unlock()
			state.publish(ctx)
		},
	}
	return httptrace.WithClientTrace(ctx, trace)
}
