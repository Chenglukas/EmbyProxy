//go:build linux

package nettune

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"syscall"
)

// KernelLimits reports net.core.rmem_max / net.core.wmem_max in bytes. A zero
// value means the limit could not be read (non-standard /proc mount).
//
// These are the ceilings the kernel applies to SO_RCVBUF / SO_SNDBUF: asking for
// more is silently truncated, which is the single most common reason a Linux
// deployment of this proxy cannot saturate its link. Stock values are 212992
// (208 KiB) on most distributions and on the WSL2 kernel.
//
// A container's /proc/sys/net/core often does not expose rmem_max at all (the
// Docker Desktop / WSL2 kernel registers only somaxconn and the xfrm_* knobs in
// a child netns). Zero therefore means "not visible from here", not "no limit":
// KernelLimitsVisible distinguishes the two cases and probeEffective measures the
// real ceiling without /proc.
func KernelLimits() (readMax, writeMax int) {
	return procSysInt("/proc/sys/net/core/rmem_max"), procSysInt("/proc/sys/net/core/wmem_max")
}

// KernelLimitsVisible reports whether net.core.rmem_max / wmem_max could be read
// from this netns at all. When false the sysctl values a container was started
// with say nothing about the ceiling that is actually in force, so any tuning has
// to be verified by measurement (see probeEffective).
func KernelLimitsVisible() bool {
	readMax, writeMax := KernelLimits()
	return readMax > 0 || writeMax > 0
}

// probeEffective returns the socket buffer size the kernel really accepted for
// want, measured directly, plus whether the measurement succeeded.
func probeEffective(want int) (int, bool) {
	if want <= 0 {
		return 0, true
	}
	if effective, ok := probeSocketBuffer(want); ok {
		return effective, true
	}
	// The probe needs nothing but a socket, so this is a deep fallback: report the
	// /proc-derived clamp and flag it as an assumption.
	return clampToKernel(want), false
}

// probeSocketBuffer asks the kernel instead of /proc: open a throwaway TCP
// socket, request want bytes in both directions, and read back what was stored.
// Linux doubles the value internally and reports the doubled number, so the
// accepted size is half of what getsockopt returns.
func probeSocketBuffer(want int) (int, bool) {
	fd, err := syscall.Socket(syscall.AF_INET, syscall.SOCK_STREAM, 0)
	if err != nil {
		return 0, false
	}
	defer syscall.Close(fd)
	accepted := make([]int, 2)
	for i, opt := range []int{syscall.SO_RCVBUF, syscall.SO_SNDBUF} {
		if err := syscall.SetsockoptInt(fd, syscall.SOL_SOCKET, opt, want); err != nil {
			return 0, false
		}
		got, err := syscall.GetsockoptInt(fd, syscall.SOL_SOCKET, opt)
		if err != nil {
			return 0, false
		}
		accepted[i] = got / 2
	}
	effective := accepted[0]
	if accepted[1] < effective {
		effective = accepted[1]
	}
	if effective <= 0 {
		return 0, false
	}
	return effective, true
}

// TCPWindowMax reports net.ipv4.tcp_rmem's third field -- the cap applied to the
// receive window when the socket buffer is small. Reported for diagnostics only;
// an explicit SO_RCVBUF is bounded by rmem_max, not by this.
func TCPWindowMax() int {
	raw := strings.TrimSpace(procSysString("/proc/sys/net/ipv4/tcp_rmem"))
	fields := strings.Fields(raw)
	if len(fields) != 3 {
		return 0
	}
	value, err := strconv.Atoi(fields[2])
	if err != nil || value < 0 {
		return 0
	}
	return value
}

func clampToKernel(size int) int {
	if size <= 0 {
		return 0
	}
	readMax, writeMax := KernelLimits()
	ceiling := 0
	if readMax > 0 && (ceiling == 0 || readMax < ceiling) {
		ceiling = readMax
	}
	if writeMax > 0 && (ceiling == 0 || writeMax < ceiling) {
		ceiling = writeMax
	}
	if ceiling > 0 && size > ceiling {
		return ceiling
	}
	return size
}

// Advice returns the sysctl commands that would let the kernel accept want
// bytes. Empty when nothing needs lifting.
func Advice(want int) []string {
	if want <= 0 {
		return nil
	}
	readMax, writeMax := KernelLimits()
	if readMax >= want && writeMax >= want {
		return nil
	}
	return []string{
		fmt.Sprintf("sysctl -w net.core.rmem_max=%d net.core.wmem_max=%d", want, want),
		fmt.Sprintf("sysctl -w net.core.rmem_default=%d net.core.wmem_default=%d", want, want),
		fmt.Sprintf("sysctl -w net.ipv4.tcp_rmem='4096 87380 %d' net.ipv4.tcp_wmem='4096 65536 %d'", want, want),
	}
}

func procSysInt(path string) int {
	raw := strings.TrimSpace(procSysString(path))
	if raw == "" {
		return 0
	}
	value, err := strconv.Atoi(raw)
	if err != nil || value < 0 {
		return 0
	}
	return value
}

func procSysString(path string) string {
	data, err := os.ReadFile(path)
	if err != nil {
		return ""
	}
	return string(data)
}
