//go:build !linux

package nettune

// KernelLimits is a no-op outside Linux: Windows and macOS grow the socket
// buffer on request (bounded by their own memory policy, not by a sysctl the
// operator has to raise), so there is nothing to report or clamp.
func KernelLimits() (readMax, writeMax int) {
	return 0, 0
}

// TCPWindowMax is Linux-only diagnostics; zero elsewhere.
func TCPWindowMax() int {
	return 0
}

// KernelLimitsVisible is Linux-only; elsewhere there is no sysctl to look at.
func KernelLimitsVisible() bool {
	return false
}

func clampToKernel(size int) int {
	return size
}

// probeEffective is a no-op outside Linux: SetReadBuffer/SetWriteBuffer are
// honoured as asked, so the request is the effective size.
func probeEffective(want int) (int, bool) {
	if want < 0 {
		want = 0
	}
	return want, true
}

// Advice is empty outside Linux because no sysctl is involved.
func Advice(want int) []string {
	return nil
}
