// Package memlimit discovers how much memory this process may actually use and
// derives every other memory-related default from that number.
//
// EmbyProxy is routinely deployed on a 1 vCPU / 1 GiB VPS in front of Emby, so
// the interesting question is not "how fast can this go on a big host" but
// "what keeps this alive and still fast when the whole box is 1 GiB". The
// defaults in nettune (32 MiB socket buffers) and copy.go (192 MiB stream
// budget) were measured on a machine with room to spare; on 1 GiB they are
// enough to push the container into the OOM killer before it serves a single
// stream (see STABILITY-AUDIT.md §7: 943 MiB of un-reclaimable socket slab).
//
// So the budget is detected once, at startup, and everything downstream is
// scaled from it: Go's soft heap limit (debug.SetMemoryLimit), GC target,
// per-socket SO_RCVBUF/SO_SNDBUF, the streaming buffer budget and the size of
// the caches that are allowed to grow. An explicit operator setting always
// wins over the derived value.
package memlimit

import (
	"os"
	"runtime/debug"
	"strconv"
	"strings"
	"sync"
)

// lowMemoryThreshold is where the "small box" profile kicks in. 1.5 GiB leaves
// room for a 1 GiB cgroup plus the usual container overhead, and matches the
// smallest instance size the project documents.
const lowMemoryThreshold = 1536 << 20

// Budget describes the memory envelope the process has to live inside.
type Budget struct {
	// Total is the detected limit in bytes: cgroup limit when one is set,
	// otherwise the machine's physical memory. Zero means "not detected".
	Total int64
	// Source names where Total came from: env, cgroup2, cgroup1, meminfo,
	// windows, unknown.
	Source string
	// Low is true when Total is small enough that the conservative profile
	// should be used. It is also true when the budget could not be detected,
	// because guessing low is the safe direction.
	Low bool
	// GoHeapLimit is the soft limit handed to the Go runtime. It is lower than
	// Total on purpose: socket buffers, page cache and the SQLite mmap live
	// outside the Go heap but inside the same cgroup, and a Go heap that grows
	// to the cgroup limit is what gets the process killed.
	GoHeapLimit int64
	// GCPercent is the GOGC target that keeps the peak close to GoHeapLimit.
	GCPercent int
}

// SocketBufferKB is the per-socket SO_RCVBUF/SO_SNDBUF size, in KiB, that the
// budget can afford. Linux doubles what is requested when it applies it, so the
// real per-socket cost is roughly twice this number.
//
// The formula keeps socket buffers at about 1/256 of the budget: 4 MiB for a
// 1 GiB box, 2 MiB for 512 MiB, and the measured-sweet-spot 32 MiB only once
// the box is large enough that reserving 64 MiB across sockets does not matter.
// A 4 MiB window already covers a 1 Gbit/s path with 30 ms RTT (3.75 MiB of
// bandwidth-delay product), which is what a 1.5 vCPU box is going to have.
func (b Budget) SocketBufferKB() int {
	if b.Total <= 0 {
		return 4096
	}
	kb := int(b.Total / 1024 / 256)
	if kb < 1024 {
		kb = 1024
	}
	if kb > 32768 {
		kb = 32768
	}
	return kb
}

// StreamBudgetMB bounds the total memory the response copier may hold in flight
// across all streams. Buffers are pooled and long-lived, so this is live heap,
// not churn: it has to leave room for the Go heap target above.
func (b Budget) StreamBudgetMB() int {
	if b.Total <= 0 {
		return 96
	}
	mb := int(b.Total >> 20)
	mb /= 6
	if mb < 32 {
		mb = 32
	}
	if mb > 192 {
		mb = 192
	}
	return mb
}

// TTLMapCapacity caps each of the three short-lived maps (line bans, progress
// throttling, playback de-duplication). Keys are node/device/session strings,
// so entries are not tiny; 20k is far more than a 1.5 vCPU box can generate
// within a TTL and keeps the worst case bounded.
func (b Budget) TTLMapCapacity() int {
	if b.Total <= 0 || b.Low {
		return 20000
	}
	return 100000
}

// LogBufferEntries sizes the in-memory console log ring.
func (b Budget) LogBufferEntries() int {
	if b.Total <= 0 || b.Low {
		return 500
	}
	return 2000
}

// LogHistoryEntriesPerFile and LogHistoryFiles size the on-disk console history.
// Their in-memory index is entriesPerFile*files LogEntry structs, which is 40k
// entries and tens of MiB of retained strings at the default 2000x20.
func (b Budget) LogHistoryEntriesPerFile() int {
	if b.Total <= 0 || b.Low {
		return 500
	}
	return 2000
}

func (b Budget) LogHistoryFiles() int {
	if b.Total <= 0 || b.Low {
		return 5
	}
	return 20
}

// MaxIdleConnsPerHost and MaxIdleConns size the upstream connection pool.
// Every idle connection pins a 64 KiB read buffer, a 64 KiB write buffer and a
// pair of kernel socket buffers, so the pool is the second largest consumer
// after the stream buffers.
func (b Budget) MaxIdleConnsPerHost() int {
	if b.Total <= 0 || b.Low {
		return 8
	}
	return 64
}

func (b Budget) MaxIdleConns() int {
	if b.Total <= 0 || b.Low {
		return 64
	}
	return 256
}

// String renders the budget for the startup log line.
func (b Budget) String() string {
	var sb strings.Builder
	sb.WriteString("source=")
	sb.WriteString(b.Source)
	sb.WriteString(" totalMB=")
	sb.WriteString(strconv.FormatInt(b.Total>>20, 10))
	sb.WriteString(" goHeapMB=")
	sb.WriteString(strconv.FormatInt(b.GoHeapLimit>>20, 10))
	sb.WriteString(" gogc=")
	sb.WriteString(strconv.Itoa(b.GCPercent))
	sb.WriteString(" low=")
	sb.WriteString(strconv.FormatBool(b.Low))
	sb.WriteString(" socketKB=")
	sb.WriteString(strconv.Itoa(b.SocketBufferKB()))
	sb.WriteString(" streamBudgetMB=")
	sb.WriteString(strconv.Itoa(b.StreamBudgetMB()))
	return sb.String()
}

var (
	once    sync.Once
	current Budget
)

// Current returns the detected budget, detecting it on first use.
func Current() Budget {
	once.Do(func() { current = detectAndTune() })
	return current
}

// Apply installs the runtime knobs that follow from the budget and returns the
// budget that was used. It is safe to call more than once; the detection itself
// happens once.
func Apply() Budget {
	return Current()
}

func detectAndTune() Budget {
	total, source := detectTotal()
	b := newBudget(total, source)

	if raw := strings.TrimSpace(os.Getenv("PROXY_GOGC")); raw != "" {
		if v, err := strconv.Atoi(raw); err == nil && v >= 1 && v <= 1000 {
			b.GCPercent = v
		}
	}
	if b.GoHeapLimit > 0 {
		debug.SetMemoryLimit(b.GoHeapLimit)
	}
	if b.GCPercent > 0 {
		debug.SetGCPercent(b.GCPercent)
	}
	return b
}

func newBudget(total int64, source string) Budget {
	b := Budget{Total: total, Source: source}
	b.Low = total <= 0 || total <= lowMemoryThreshold
	switch {
	case total <= 0:
		b.GoHeapLimit = 0
		b.GCPercent = 50
	case b.Low:
		// A small box has to survive the sum of its parts: the Go heap, the
		// kernel-side socket buffers (roughly 2x SO_RCVBUF per connection) and
		// the page cache the SQLite WAL and the image cache keep warm.
		b.GoHeapLimit = total * 65 / 100
		b.GCPercent = 50
	default:
		b.GoHeapLimit = total * 80 / 100
		b.GCPercent = 100
	}
	return b
}

// detectTotal resolves the byte budget and where it came from.
func detectTotal() (int64, string) {
	if raw := strings.TrimSpace(os.Getenv("PROXY_MEMORY_LIMIT_MB")); raw != "" {
		if mb, err := strconv.ParseInt(raw, 10, 64); err == nil && mb > 0 {
			return mb << 20, "env"
		}
	}
	if v, src := detectCgroup(); v > 0 {
		return v, src
	}
	if v := physicalMemory(); v > 0 {
		return v, "meminfo"
	}
	return 0, "unknown"
}
