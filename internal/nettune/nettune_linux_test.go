//go:build linux

package nettune

import "testing"

// The socket buffer size has to be measured, not read from /proc: a container's
// netns frequently hides net.core.* (Docker Desktop / WSL2 exposes only
// somaxconn and the xfrm_* knobs), so a /proc-based clamp silently reports the
// requested size as if the kernel had accepted it.
func TestProbeReportsWhatTheKernelAccepted(t *testing.T) {
	want := 32 << 20
	effective, known := probeSocketBuffer(want)
	if !known {
		t.Fatalf("probeSocketBuffer(%d) could not measure the ceiling", want)
	}
	if effective <= 0 {
		t.Fatalf("probeSocketBuffer(%d) = %d, want a positive size", want, effective)
	}
	if effective > want {
		t.Fatalf("probeSocketBuffer(%d) = %d, kernel cannot accept more than asked", want, effective)
	}
}

// EffectiveKnown must be true on Linux whenever a socket can be opened -- the
// whole point of the probe is that it works with /proc unavailable.
func TestEffectiveKnownAfterProbe(t *testing.T) {
	if !EffectiveKnown() {
		t.Fatal("EffectiveKnown() = false: the socket probe failed, so the reported size is an assumption")
	}
	if got, want := BufferSize(), RequestedSize(); got == 0 || got > want {
		t.Fatalf("BufferSize() = %d, RequestedSize() = %d: effective size must be in (0, requested]", got, want)
	}
}

// SetBufferKB must record the request as asked and report the size the kernel
// really granted. The granted size is a property of the host, not of the code:
// a stock kernel (and every GitHub runner and container netns) caps
// net.core.rmem_max at 212992, so asserting the full 4 MiB lands only on hosts
// that already raised the sysctl. Assert the invariants that hold everywhere
// instead -- the request is remembered, and the effective size stays inside
// (0, requested].
func TestSetBufferKBKeepsProbeConsistent(t *testing.T) {
	defer SetBufferKB(DefaultBufferSize >> 10)
	const wantKB = 4 << 10 // 4 MiB
	SetBufferKB(wantKB)
	if got, want := RequestedSize(), min(wantKB<<10, maxSafeBufferSize()); got != want {
		t.Fatalf("RequestedSize() after SetBufferKB(%d) = %d, want %d", wantKB, got, want)
	}
	if got := BufferSize(); got <= 0 || got > RequestedSize() {
		t.Fatalf("BufferSize() = %d after SetBufferKB(%d), want in (0, %d]", got, wantKB, RequestedSize())
	}
	if !EffectiveKnown() {
		t.Fatal("EffectiveKnown() = false after SetBufferKB")
	}
	SetBufferKB(0)
	if got := BufferSize(); got != 0 {
		t.Fatalf("BufferSize() after SetBufferKB(0) = %d, want 0 (tuning disabled)", got)
	}
	if !EffectiveKnown() {
		t.Fatal("EffectiveKnown() = false with tuning disabled")
	}
}
