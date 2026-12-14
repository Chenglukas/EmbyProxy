package memlimit

import "testing"

func TestBudgetScalesWithMemory(t *testing.T) {
	cases := []struct {
		name       string
		total      int64
		wantLow    bool
		wantSocket int
		wantStream int
		wantTTL    int
		wantHeap   int64
	}{
		// The documented minimum deployment: 1 vCPU, 1 GiB.
		{"1GiB", 1 << 30, true, 4096, 170, 20000, 1 << 30 * 65 / 100},
		{"512MiB", 512 << 20, true, 2048, 85, 20000, 512 << 20 * 65 / 100},
		{"2GiB", 2 << 30, false, 8192, 192, 100000, 2 << 30 * 80 / 100},
		{"8GiB", 8 << 30, false, 32768, 192, 100000, 8 << 30 * 80 / 100},
		// Undetected: assume the small profile rather than the big one.
		{"unknown", 0, true, 4096, 96, 20000, 0},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			b := newBudget(tc.total, "test")
			if b.Low != tc.wantLow {
				t.Fatalf("Low=%v want %v", b.Low, tc.wantLow)
			}
			if got := b.SocketBufferKB(); got != tc.wantSocket {
				t.Fatalf("SocketBufferKB=%d want %d", got, tc.wantSocket)
			}
			if got := b.StreamBudgetMB(); got != tc.wantStream {
				t.Fatalf("StreamBudgetMB=%d want %d", got, tc.wantStream)
			}
			if got := b.TTLMapCapacity(); got != tc.wantTTL {
				t.Fatalf("TTLMapCapacity=%d want %d", got, tc.wantTTL)
			}
			if b.GoHeapLimit != tc.wantHeap {
				t.Fatalf("GoHeapLimit=%d want %d", b.GoHeapLimit, tc.wantHeap)
			}
			if b.GCPercent <= 0 {
				t.Fatalf("GCPercent=%d must be positive", b.GCPercent)
			}
		})
	}
}

// A 1 GiB box must never hand out the 32 MiB socket buffer that the audit found
// OOM-kills 16 concurrent streams: the kernel bills about twice the request as
// un-reclaimable slab.
func TestSmallBudgetNeverGetsLargeSocketBuffers(t *testing.T) {
	b := newBudget(1<<30, "test")
	if b.SocketBufferKB() > 8192 {
		t.Fatalf("socket buffer %d KiB is too large for a 1 GiB budget", b.SocketBufferKB())
	}
	if b.StreamBudgetMB()*3 > int(b.Total>>20) {
		t.Fatalf("stream budget %d MB is more than a third of %d MB", b.StreamBudgetMB(), b.Total>>20)
	}
}
