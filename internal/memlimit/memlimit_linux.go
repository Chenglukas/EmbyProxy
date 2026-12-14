//go:build linux

package memlimit

import (
	"bufio"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

// detectCgroup reports the memory ceiling of the cgroup this process lives in.
//
// cgroup v2 publishes a single memory.max; v1 has memory.limit_in_bytes. Both
// report a sentinel meaning "unlimited" (the string "max" on v2, a value close
// to 1<<63 on v1), and both are frequently absent when the process runs outside
// a container or inside a namespace that does not expose the file. Every one of
// those cases falls through to the next source instead of guessing.
func detectCgroup() (int64, string) {
	if v, ok := readCgroupV2(); ok {
		return v, "cgroup2"
	}
	if v, ok := readCgroupV1(); ok {
		return v, "cgroup1"
	}
	return 0, ""
}

func readCgroupV2() (int64, bool) {
	paths := []string{"/sys/fs/cgroup/memory.max"}
	if rel := cgroupPathFromProc("/sys/fs/cgroup"); rel != "" {
		paths = append([]string{filepath.Join("/sys/fs/cgroup", rel, "memory.max")}, paths...)
	}
	for _, path := range paths {
		raw, err := os.ReadFile(path)
		if err != nil {
			continue
		}
		value := strings.TrimSpace(string(raw))
		if value == "" || value == "max" {
			continue
		}
		n, err := strconv.ParseInt(value, 10, 64)
		if err != nil || n <= 0 || n >= 1<<60 {
			continue
		}
		return n, true
	}
	return 0, false
}

func readCgroupV1() (int64, bool) {
	paths := []string{"/sys/fs/cgroup/memory/memory.limit_in_bytes"}
	if rel := cgroupPathFromProc("/sys/fs/cgroup/memory"); rel != "" {
		paths = append([]string{filepath.Join("/sys/fs/cgroup/memory", rel, "memory.limit_in_bytes")}, paths...)
	}
	for _, path := range paths {
		raw, err := os.ReadFile(path)
		if err != nil {
			continue
		}
		n, err := strconv.ParseInt(strings.TrimSpace(string(raw)), 10, 64)
		if err != nil || n <= 0 || n >= 1<<60 {
			continue
		}
		return n, true
	}
	return 0, false
}

// cgroupPathFromProc extracts this process's cgroup path from /proc/self/cgroup
// so the limit file of the *own* cgroup is read rather than the mount root's,
// which on a systemd host belongs to the whole slice tree.
func cgroupPathFromProc(mount string) string {
	f, err := os.Open("/proc/self/cgroup")
	if err != nil {
		return ""
	}
	defer f.Close()
	wantV2 := mount == "/sys/fs/cgroup"
	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		line := scanner.Text()
		parts := strings.SplitN(line, ":", 3)
		if len(parts) != 3 {
			continue
		}
		// v2: "0::/path"; v1: "N:memory:/path".
		isV2 := parts[0] == "0" && parts[1] == ""
		if wantV2 != isV2 {
			continue
		}
		if !wantV2 && !containsController(parts[1], "memory") {
			continue
		}
		rel := strings.TrimPrefix(filepath.Clean(parts[2]), "/")
		if rel == "." || rel == "" {
			return ""
		}
		return rel
	}
	return ""
}

func containsController(list, name string) bool {
	for _, item := range strings.Split(list, ",") {
		if strings.TrimSpace(item) == name {
			return true
		}
	}
	return false
}

// physicalMemory reads MemTotal from /proc/meminfo, which is the fallback for a
// bare-metal or non-cgroup deployment.
func physicalMemory() int64 {
	f, err := os.Open("/proc/meminfo")
	if err != nil {
		return 0
	}
	defer f.Close()
	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		line := scanner.Text()
		if !strings.HasPrefix(line, "MemTotal:") {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) < 2 {
			return 0
		}
		kb, err := strconv.ParseInt(fields[1], 10, 64)
		if err != nil || kb <= 0 {
			return 0
		}
		return kb << 10
	}
	return 0
}
