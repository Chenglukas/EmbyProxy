//go:build linux

package proxy

import (
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"strconv"
	"time"

	"golang.org/x/sys/unix"
)

// spliceSupported reports that this build can move bytes inside the kernel.
const spliceSupported = true

// spliceReadIdle bounds how long the pump waits on a silent upstream. A playing
// media stream never pauses upstream for that long, so a stall is a dead
// connection and the tail is cheaper to re-fetch than to wait out.
func spliceReadIdle() time.Duration {
	if raw := os.Getenv("PROXY_SPLICE_IDLE"); raw != "" {
		if ms, err := strconv.Atoi(raw); err == nil && ms >= 500 && ms <= 600000 {
			return time.Duration(ms) * time.Millisecond
		}
	}
	return 5 * time.Second
}

// splicePipeBytes is how much pipe capacity we ask the kernel for. A fresh pipe holds
// only 64 KiB, so a megabyte request still costs 16 socket->pipe splices and 16
// pipe->socket splices; growing it to 1 MiB cuts the syscall count 16x on a path
// that runs for hours per viewer. fcntl caps the request at
// /proc/sys/fs/pipe-max-size, so a refusal is harmless: keep what we got.
func splicePipeBytes() int {
	if raw := os.Getenv("PROXY_SPLICE_PIPE_KB"); raw != "" {
		if kb, err := strconv.Atoi(raw); err == nil && kb >= 64 && kb <= 16384 {
			return kb * 1024
		}
	}
	return 1 << 20
}

// spliceBody moves exactly want bytes from upstream to client without ever
// copying them into userspace.
//
// socket -> pipe -> socket is the only shape Linux accepts: splice(2) requires at
// least one end to be a pipe.
//
// Both sockets stay in non-blocking mode and stay registered with the Go
// netpoller: every splice call runs inside RawConn.Read/Write, which parks the
// goroutine until the socket is ready instead of pinning an OS thread for the
// whole stream. That keeps the zero-copy path cheap at high concurrency (a
// blocking dup per stream costs one thread each, and Go's thread budget is the
// first thing a busy relay runs out of), and it keeps deadlines working: the
// poller turns an expired deadline into ErrDeadlineExceeded, so a silent upstream
// is detected in seconds rather than at the next TCP timeout.
func (h *Handler) spliceBody(client, upstream *net.TCPConn, want int64) (int64, error) {
	if client == nil || upstream == nil {
		return 0, os.ErrInvalid
	}
	moved, err := splicePump(upstream, client, want)
	if err == nil && moved < want {
		// The upstream closed before Content-Length bytes arrived. Report it as a
		// short read so the caller can repair the stream with a ranged re-request
		// instead of ending the response early.
		err = io.ErrUnexpectedEOF
	}
	return moved, err
}

// spliceFlags stays 0 on purpose. SPLICE_F_MOVE lets the kernel hand pages
// between sockets by reference, but on a receive queue whose head skb was already
// partially consumed by an earlier read it drops the unconsumed remainder of that
// skb. That showed up as a ~61 KiB hole mid-stream (and, before the tail guard
// existed, as a stream that hung at the end). Copying through the pipe inside the
// kernel costs one pass over the data and keeps the byte stream exact.
const spliceFlags = 0

// splicePump is the raw loop: src -> pipe -> dst, both ends polled.
func splicePump(src, dst *net.TCPConn, want int64) (int64, error) {
	srcRaw, err := src.SyscallConn()
	if err != nil {
		return 0, err
	}
	dstRaw, err := dst.SyscallConn()
	if err != nil {
		return 0, err
	}

	var pipe [2]int
	if err := unix.Pipe2(pipe[:], unix.O_CLOEXEC); err != nil {
		return 0, err
	}
	defer unix.Close(pipe[0])
	defer unix.Close(pipe[1])
	// Non-blocking pipe: the pump is driven by the socket pollers, so a splice
	// call must never park the thread on the pipe end.
	_ = unix.SetNonblock(pipe[0], true)
	_ = unix.SetNonblock(pipe[1], true)

	pipeCap := 64 << 10
	if probe := splicePipeBytes(); probe > 0 {
		if size, err := unix.FcntlInt(uintptr(pipe[0]), unix.F_SETPIPE_SZ, probe); err == nil && size > 0 {
			pipeCap = size
		}
	}

	readIdle := spliceReadIdle()
	writeIdle := proxyConnIdleTimeout
	total := int64(0)
	calls := 0
	maxIn, maxOut := int64(0), int64(0)
	var maxWait time.Duration
	defer func() {
		_ = src.SetReadDeadline(time.Time{})
		_ = dst.SetWriteDeadline(time.Time{})
	}()

	for total < want {
		chunk := want - total
		if chunk > spliceChunkSize {
			chunk = spliceChunkSize
		}
		if limit := int64(pipeCap); chunk > limit {
			chunk = limit
		}

		callStart := time.Now()
		var n int64
		var spliceErr error
		_ = src.SetReadDeadline(time.Now().Add(readIdle))
		pollErr := srcRaw.Read(func(fd uintptr) bool {
			// unix.Splice 返回 int：32 位平台（linux/386、linux/arm）上它小于
			// int64，直接赋给 n 会编译失败，所以先接住再显式转换。
			wrote, err := unix.Splice(int(fd), nil, pipe[1], nil, int(chunk), spliceFlags)
			n, spliceErr = int64(wrote), err
			return spliceErr != unix.EAGAIN
		})
		calls++
		if waited := time.Since(callStart); waited > maxWait {
			maxWait = waited
		}
		if pollErr != nil {
			if errors.Is(pollErr, os.ErrDeadlineExceeded) {
				return total, errSpliceIdle
			}
			return total, pollErr
		}
		if n < 0 {
			switch spliceErr {
			case unix.EINTR, unix.EAGAIN:
				continue
			}
			return total, spliceErr
		}
		if n == 0 {
			spliceTracef("splicePump moved=%d calls=%d pipe=%d (eof)", total, calls, pipeCap)
			return total, nil
		}
		if n > maxIn {
			maxIn = n
		}

		sent := int64(0)
		for sent < n {
			var m int64
			var writeErr error
			_ = dst.SetWriteDeadline(time.Now().Add(writeIdle))
			pollErr := dstRaw.Write(func(fd uintptr) bool {
				wrote, err := unix.Splice(pipe[0], nil, int(fd), nil, int(n-sent), spliceFlags)
				m, writeErr = int64(wrote), err
				return writeErr != unix.EAGAIN
			})
			if pollErr != nil {
				if errors.Is(pollErr, os.ErrDeadlineExceeded) {
					return total + sent, errSpliceWriteStall
				}
				return total + sent, fmt.Errorf("%w: %v", errSpliceClientWrite, pollErr)
			}
			if m < 0 {
				switch writeErr {
				case unix.EINTR, unix.EAGAIN:
					continue
				}
				return total + sent, fmt.Errorf("%w: %v", errSpliceClientWrite, writeErr)
			}
			if m == 0 {
				return total + sent, fmt.Errorf("%w: %v", errSpliceClientWrite, io.ErrClosedPipe)
			}
			sent += m
			if m > maxOut {
				maxOut = m
			}
		}
		total += n
	}
	spliceTracef("splicePump moved=%d calls=%d maxIn=%d maxOut=%d maxWait=%s pipe=%d",
		total, calls, maxIn, maxOut, maxWait, pipeCap)
	return total, nil
}
