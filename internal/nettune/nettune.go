// Package nettune raises the socket buffer sizes used by the data plane.
//
// A proxy moves every byte twice: once out of the upstream socket and once into
// the client socket. With the OS defaults (64 KiB on Windows, 208 KiB on a stock
// Linux) a single stream is bounded by buffers-per-round-trip rather than by the
// link, which is why a 512 MiB transfer tops out far below line rate even when
// the CPU sits idle. Enlarging both ends of each hop removes that ceiling.
//
// Measured on this codebase with a single 512 MiB loopback stream, end to end
// through the proxy: 0.42 GiB/s at the OS defaults, 1.88 GiB/s with 16 MiB
// buffers, 2.05 GiB/s with 32 MiB, 1.76 GiB/s with 64 MiB (past the sweet spot),
// against a 2.21 GiB/s direct-transfer baseline. Both ends of every hop have to
// grow -- raising only one side stays at ~0.5-0.9 GiB/s.
//
// Linux clamps SO_RCVBUF/SO_SNDBUF to net.core.rmem_max / net.core.wmem_max
// (208 KiB on most distributions) and silently ignores the rest. Clamp reports
// that so callers can log the number the kernel really accepted instead of the
// one that was asked for.
package nettune

import (
	"net"
	"os"
	"strconv"
	"strings"
	"sync/atomic"

	"embyproxy/internal/memlimit"
)

// DefaultBufferSize is the ceiling for the per-socket buffer target: the
// measured fastest point on a host with memory to spare (16 MiB is ~8% slower,
// 64 MiB regresses). It is no longer applied unconditionally -- see
// defaultBufferSize, which scales it down to what the deployment can actually
// pay for. On a 1 GiB box the kernel bills roughly 2x SO_RCVBUF per connection
// as un-reclaimable slab, and 32 MiB per socket is what turns a 16-stream
// container into an OOM kill (STABILITY-AUDIT.md §7).
const DefaultBufferSize = 32 << 20

// maxBufferSize caps what the admin API may configure so a typo cannot ask the
// kernel for hundreds of megabytes per socket.
const maxBufferSize = 64 << 20

// defaultBufferSize is the size used when nothing overrides it: the budget's
// recommendation (1/256 of the memory limit) capped at the measured optimum.
// A 1 GiB VPS lands on 4 MiB, which is the bandwidth-delay product of a
// 1 Gbit/s path at 30 ms RTT; a 4 GiB+ host still gets the full 32 MiB.
func defaultBufferSize() int {
	size := memlimit.Current().SocketBufferKB() << 10
	if size > DefaultBufferSize {
		size = DefaultBufferSize
	}
	if size < 0 {
		size = 0
	}
	return size
}

// maxSafeBufferSize bounds an explicit setting as well. On the small profile the
// ceiling is the budget's own recommendation: the kernel applies roughly twice
// the requested size, and doubling the recommendation on top of that is what
// puts a 1 GiB box back on the OOM path. Larger hosts keep the absolute cap.
func maxSafeBufferSize() int {
	budget := memlimit.Current()
	if !budget.Low {
		return maxBufferSize
	}
	size := budget.SocketBufferKB() << 10
	if size > maxBufferSize {
		size = maxBufferSize
	}
	return size
}

var currentSize atomic.Int64

// effectiveKnown records whether BufferSize is a measurement or an assumption.
// On Linux the ceiling normally comes from /proc/sys/net/core/rmem_max, but some
// kernels do not expose net.core.* inside a container's netns at all (Docker
// Desktop on WSL2 is the notable one: only somaxconn and the xfrm_* knobs are
// visible). There the /proc read returns 0 and reporting the requested size as
// effective would be a lie -- a container can look tuned while running on the
// 208 KiB stock ceiling. So the size is probed empirically instead: set
// SO_RCVBUF/SO_SNDBUF on a throwaway socket and read back what the kernel
// actually accepted. effectiveKnown is false only when even that fails.
var effectiveKnown atomic.Bool

func init() {
	size := envBufferSize()
	if limit := maxSafeBufferSize(); size > limit {
		size = limit
	}
	requested.Store(int64(size))
	effective, known := probeEffective(size)
	currentSize.Store(int64(effective))
	effectiveKnown.Store(known)
}

func envBufferSize() int {
	raw := os.Getenv("PROXY_SOCKET_BUFFER_KB")
	if raw == "" {
		return defaultBufferSize()
	}
	kb, err := strconv.Atoi(raw)
	if err != nil || kb < 0 {
		return defaultBufferSize()
	}
	return kb << 10
}

// EnvOverrideKB reports a valid explicit PROXY_SOCKET_BUFFER_KB setting. Startup
// uses this to avoid overwriting the operator's environment choice with a
// saved/default database value.
func EnvOverrideKB() (int, bool) {
	raw := strings.TrimSpace(os.Getenv("PROXY_SOCKET_BUFFER_KB"))
	if raw == "" {
		return 0, false
	}
	kb, err := strconv.Atoi(raw)
	if err != nil || kb < 0 {
		return 0, false
	}
	return kb, true
}

// BufferSize reports the active per-socket buffer size in bytes, already clamped
// to what the kernel allows. A value of 0 means tuning is disabled.
func BufferSize() int {
	return int(currentSize.Load())
}

// RequestedSize reports what the configuration asked for before the kernel
// ceiling was applied. It differs from BufferSize only when the platform would
// have silently truncated the request.
func RequestedSize() int {
	return int(requested.Load())
}

// EffectiveKnown reports whether BufferSize is what the kernel really accepted
// rather than what was asked for. False means the kernel would not tell us: the
// /proc ceiling was unreadable and the socket probe failed too, so the reported
// size is the request and may be optimistic.
func EffectiveKnown() bool {
	return effectiveKnown.Load()
}

var requested atomic.Int64

// SetBufferKB applies a configured size at runtime. Values outside
// 0..maxSafeBufferSize are clamped, and 0 turns tuning off (useful for A/B
// tests). On the small profile the ceiling is derived from the memory budget so
// that a saved 32768 cannot resurrect the OOM path from a previous install.
// Connections that are already open keep their old size; new ones pick this up.
func SetBufferKB(kb int) {
	if kb < 0 {
		kb = 0
	}
	size := kb << 10
	if limit := maxSafeBufferSize(); size > limit {
		size = limit
	}
	requested.Store(int64(size))
	effective, known := probeEffective(size)
	currentSize.Store(int64(effective))
	effectiveKnown.Store(known)
}

// TuneTCP enlarges both directions of a TCP connection. Non-TCP connections are
// left alone, and a failure to apply the option is not fatal.
func TuneTCP(conn net.Conn, size int) {
	tcp, ok := conn.(*net.TCPConn)
	if !ok || size <= 0 {
		return
	}
	_ = tcp.SetReadBuffer(size)
	_ = tcp.SetWriteBuffer(size)
}

// TuneListener applies TuneTCP to every accepted connection. The size is read at
// accept time, so a value changed through SetBufferKB applies to the next
// connection without restarting the listener.
func TuneListener(ln net.Listener) net.Listener {
	if ln == nil {
		return ln
	}
	return &tunedListener{Listener: ln}
}

type tunedListener struct {
	net.Listener
}

func (l *tunedListener) Accept() (net.Conn, error) {
	conn, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	TuneTCP(conn, BufferSize())
	return conn, nil
}
