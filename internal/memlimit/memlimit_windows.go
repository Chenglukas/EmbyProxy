//go:build windows

package memlimit

import (
	"syscall"
	"unsafe"
)

// detectCgroup has no meaning on Windows; Docker Desktop and WSL2 report their
// limits through the Linux side of the boundary.
func detectCgroup() (int64, string) { return 0, "" }

// memoryStatusEx mirrors the Win32 MEMORYSTATUSEX structure. x/sys/windows
// exposes the memory constants but not this call, so it is bound by hand.
type memoryStatusEx struct {
	Length               uint32
	MemoryLoad           uint32
	TotalPhys            uint64
	AvailPhys            uint64
	TotalPageFile        uint64
	AvailPageFile        uint64
	TotalVirtual         uint64
	AvailVirtual         uint64
	AvailExtendedVirtual uint64
}

var procGlobalMemoryStatusEx = syscall.NewLazyDLL("kernel32.dll").NewProc("GlobalMemoryStatusEx")

// physicalMemory asks the kernel for installed RAM. On a Windows development
// box this keeps the derived defaults honest instead of falling back to the
// "unknown means assume low" branch, which would silently cap the dev build at
// the smallest profile.
func physicalMemory() int64 {
	var status memoryStatusEx
	status.Length = uint32(unsafe.Sizeof(status))
	ret, _, _ := procGlobalMemoryStatusEx.Call(uintptr(unsafe.Pointer(&status)))
	if ret == 0 {
		return 0
	}
	return int64(status.TotalPhys)
}
