//go:build !linux

package proxy

import (
	"errors"
	"net"
)

// errSpliceUnsupported is returned on platforms without splice(2). The caller
// falls back to the pipelined copy, which is the only path Windows and macOS
// have ever used.
var errSpliceUnsupported = errors.New("splice is not available on this platform")

// spliceBody is unavailable outside Linux: there is no kernel-level
// socket-to-socket copy, so the pipelined userspace copy stays in charge.
func (h *Handler) spliceBody(client, upstream *net.TCPConn, want int64) (int64, error) {
	return 0, errSpliceUnsupported
}

// errSpliceIdle is declared in splice.go: both build flavours share it so the
// resume path can branch on it without a platform tag.

const spliceSupported = false
