//go:build !linux && !windows

package memlimit

// detectCgroup is Linux-only.
func detectCgroup() (int64, string) { return 0, "" }

// physicalMemory is unknown on this platform, so Budget falls back to the
// conservative profile unless PROXY_MEMORY_LIMIT_MB is set.
func physicalMemory() int64 { return 0 }
