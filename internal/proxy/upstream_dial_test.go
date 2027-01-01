package proxy

import (
	"net"
	"testing"
	"time"

	"embyproxy/internal/nettune"
)

// Regression: raw-direct cloud links use dialPublicOnlyWithIdleTimeout instead
// of dialWithIdleTimeout. It used to return the idle-deadline wrapper without
// tuning the TCP socket, so that playback path alone ran on the OS default
// socket buffers. Both dialers must hand every connection to this wrapper.
func TestWrapUpstreamConnTunesSocketAndAppliesIdleDeadline(t *testing.T) {
	oldTune := tuneUpstreamTCP
	t.Cleanup(func() { tuneUpstreamTCP = oldTune })
	var calls int
	var gotSize int
	tuneUpstreamTCP = func(_ net.Conn, size int) {
		calls++
		gotSize = size
	}

	client, server := net.Pipe()
	defer client.Close()
	defer server.Close()

	t.Setenv("PROXY_NO_IDLE_DEADLINE", "")
	wrapped := wrapUpstreamConn(client, 3*time.Second)
	if calls != 1 {
		t.Fatalf("socket tuning calls = %d, want 1", calls)
	}
	if gotSize != nettune.BufferSize() {
		t.Fatalf("socket tuning size = %d, want active buffer size %d", gotSize, nettune.BufferSize())
	}
	idle, ok := wrapped.(*idleTimeoutConn)
	if !ok {
		t.Fatalf("wrapped connection is %T, want *idleTimeoutConn", wrapped)
	}
	if idle.timeout != 3*time.Second {
		t.Fatalf("idle timeout = %v, want 3s", idle.timeout)
	}

	t.Setenv("PROXY_NO_IDLE_DEADLINE", "1")
	raw := wrapUpstreamConn(client, 3*time.Second)
	if raw != client {
		t.Fatal("PROXY_NO_IDLE_DEADLINE must bypass the idle wrapper")
	}
	if calls != 2 {
		t.Fatalf("socket tuning calls after second wrap = %d, want 2", calls)
	}
}
