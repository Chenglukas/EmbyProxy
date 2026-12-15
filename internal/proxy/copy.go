package proxy

import (
	"io"
	"os"
	"strconv"
	"sync"
	"sync/atomic"

	"embyproxy/internal/memlimit"
)

// Stream copy buffer geometry.
//
// A media proxy moves bytes between two sockets. A strict read-then-write loop
// leaves the upstream socket idle while the client socket is being written to,
// so the throughput of a single connection collapses to (socket buffer)/(wakeup
// latency) instead of the link rate. Reading one chunk ahead while the previous
// chunk is still being written keeps the upstream connection continuously
// drained and overlaps the two directions.
//
// streamBufferSize/streamBufferDepth describe the geometry used while the proxy
// is under little load. It is deliberately the largest geometry that measured
// well: 1 MiB chunks with three in flight is what lifted a single stream from
// 0.42 to ~2.0 GiB/s on loopback.
//
// The geometry shrinks as concurrent copies accumulate, because the buffers are
// borrowed for the whole lifetime of a stream: N streams x depth chunks x chunk
// size is resident memory. At the maximum geometry a hundred concurrent viewers
// would pin ~300 MiB of buffers regardless of how little of it they use, which
// is exactly the shape that gets a container OOM-killed. Under pressure the copy
// degrades to smaller chunks instead -- throughput per stream stays well above
// link rate, the aggregate stays flat, and memory stays bounded.
const (
	streamBufferSize  = 1 << 20 // 1 MiB per chunk (max geometry)
	streamBufferDepth = 3       // chunks kept in flight per stream (max geometry)

	streamMinBufferSize  = 64 << 10
	streamMinBufferDepth = 2
)

// defaultStreamBudgetBytes bounds the memory lent out to in-flight stream
// copies. The value is derived from the detected memory budget (1/6 of it, so a
// 1 GiB box gets ~170 MiB and a 512 MiB container ~85 MiB) and can be
// overridden with PROXY_STREAM_BUDGET_MB. Pooled buffers are live heap for the
// whole lifetime of a stream, so this ceiling is what keeps the Go heap under
// its soft limit while a few dozen viewers are streaming.
var defaultStreamBudgetBytes = func() int {
	budget := memlimit.Current()
	return budget.StreamBudgetMB() << 20
}()

const streamBudgetMaxBytes = 4096 << 20

type streamGeometry struct {
	size  int
	depth int
}

func (g streamGeometry) bytes() int64 {
	return int64(g.size) * int64(g.depth)
}

var (
	streamReserved     atomic.Int64
	streamBudgetLimits atomic.Int64 // bytes
)

func init() {
	streamBudgetLimits.Store(int64(envStreamBudget()))
}

func envStreamBudget() int {
	raw := os.Getenv("PROXY_STREAM_BUDGET_MB")
	if raw == "" {
		return defaultStreamBudgetBytes
	}
	mb, err := strconv.Atoi(raw)
	if err != nil || mb <= 0 {
		return defaultStreamBudgetBytes
	}
	if mb > streamBudgetMaxBytes>>20 {
		mb = streamBudgetMaxBytes >> 20
	}
	return mb << 20
}

// StreamBudget stats are exposed for the admin diagnostics page: how many bytes
// of copy buffers are lent out right now, against the configured ceiling.
func StreamBudget() (reserved, limit int64) {
	return streamReserved.Load(), streamBudgetLimits.Load()
}

// pickStreamGeometry chooses the largest geometry that still leaves headroom in
// the shared buffer budget. Integer comparisons only: this runs on every stream
// start and must not allocate or divide slowly.
func pickStreamGeometry() streamGeometry {
	budget := streamBudgetLimits.Load()
	used := streamReserved.Load()
	switch {
	case used*2 < budget:
		return streamGeometry{size: streamBufferSize, depth: streamBufferDepth}
	case used*4 < budget*3:
		return streamGeometry{size: streamBufferSize / 2, depth: streamBufferDepth}
	case used*8 < budget*7:
		return streamGeometry{size: streamBufferSize / 4, depth: streamMinBufferDepth}
	case used < budget:
		return streamGeometry{size: streamBufferSize / 8, depth: streamMinBufferDepth}
	default:
		return streamGeometry{size: streamMinBufferSize, depth: streamMinBufferDepth}
	}
}

func reserveStreamBytes(want int64) bool {
	for {
		used := streamReserved.Load()
		if used+want > streamBudgetLimits.Load() {
			return false
		}
		if streamReserved.CompareAndSwap(used, used+want) {
			return true
		}
	}
}

func releaseStreamBytes(n int64) {
	if n > 0 {
		streamReserved.Add(-n)
	}
}

// capGeometryToHint shrinks a geometry that would pin more buffer than the
// response can possibly use. Range requests (aria2c, players doing piecewise
// reads) and the JSON/image APIs are often far smaller than the 3 MiB maximum
// pipeline, so charging every one of them for three 1 MiB chunks wastes memory
// exactly when many short downloads run at once. A hint <= 0 means "length
// unknown" and leaves the geometry untouched.
func capGeometryToHint(g streamGeometry, hint int64) streamGeometry {
	if hint <= 0 {
		return g
	}
	for g.bytes() > hint {
		switch {
		case g.size > streamMinBufferSize:
			g.size /= 2
			if g.depth > streamMinBufferDepth {
				g.depth = streamMinBufferDepth
			}
		case g.depth > 1:
			g.depth--
		default:
			return g
		}
	}
	return g
}

// acquireStreamGeometry reserves buffer budget for one copy, shrinking the
// chunk size and then the depth until the reservation fits. The smallest stage
// (64 KiB x 1) is tiny enough that it effectively always fits; if even that
// fails the caller runs unbuffered rather than queueing behind other streams.
func acquireStreamGeometry() (streamGeometry, bool) {
	return acquireStreamGeometryFor(0)
}

// acquireStreamGeometryFor is acquireStreamGeometry with an optional
// upper bound on the bytes this copy can carry (the response length). The hint
// first caps the geometry, then the usual budget shrink loop applies.
func acquireStreamGeometryFor(hint int64) (streamGeometry, bool) {
	geom := capGeometryToHint(pickStreamGeometry(), hint)
	for {
		if reserveStreamBytes(geom.bytes()) {
			return geom, true
		}
		switch {
		case geom.size > streamMinBufferSize:
			geom.size /= 2
			if geom.depth > streamMinBufferDepth {
				geom.depth = streamMinBufferDepth
			}
		case geom.depth > 1:
			geom.depth--
		default:
			return streamGeometry{}, false
		}
	}
}

// bucketPool keeps one sync.Pool per chunk size so a stream that ran at 1 MiB
// and a stream that ran at 256 KiB do not poison each other's cache.
type bucketPool struct {
	size int
	pool sync.Pool
}

func newBucketPool(size int) *bucketPool {
	b := &bucketPool{size: size}
	b.pool.New = func() any {
		buf := make([]byte, size)
		return &buf
	}
	return b
}

func (b *bucketPool) get() []byte {
	if v, ok := b.pool.Get().(*[]byte); ok && cap(*v) >= b.size {
		return (*v)[:b.size]
	}
	return make([]byte, b.size)
}

func (b *bucketPool) put(buf []byte) {
	if cap(buf) < b.size {
		return
	}
	slice := buf[:b.size]
	b.pool.Put(&slice)
}

var streamPools sync.Map // int -> *bucketPool

func streamPoolFor(size int) *bucketPool {
	if v, ok := streamPools.Load(size); ok {
		return v.(*bucketPool)
	}
	pool := newBucketPool(size)
	actual, _ := streamPools.LoadOrStore(size, pool)
	return actual.(*bucketPool)
}

// getStreamBuffer borrows a chunk at the maximum geometry. Kept for callers that
// copy without pipelining.
func getStreamBuffer() []byte {
	return streamPoolFor(streamBufferSize).get()
}

func putStreamBuffer(buf []byte) {
	if cap(buf) < streamBufferSize {
		return
	}
	streamPoolFor(streamBufferSize).put(buf)
}

type streamChunk struct {
	buf []byte
	n   int
	err error
}

// copyStreamPipelined moves bytes from reader to writer with read-ahead.
//
// It reports the read-side and write-side errors separately so the resume logic
// can tell "upstream stalled" from "client went away" without guessing.
func copyStreamPipelined(writer *bodyCopyWriter, reader *bodyCopyReader) (int64, error, error) {
	return copyStreamPipelinedHint(writer, reader, 0)
}

// copyStreamPipelinedHint is copyStreamPipelined for a response whose length is
// known (hint > 0). Bodies that fit in a single minimum chunk skip the read-ahead
// goroutine entirely; larger bodies keep the pipeline but never reserve more
// buffer than the body itself. Full-size media streams (hint == 0 or > 3 MiB at
// low load) still get the 1 MiB x 3 geometry, so throughput is unchanged.
func copyStreamPipelinedHint(writer *bodyCopyWriter, reader *bodyCopyReader, hint int64) (int64, error, error) {
	// With just one buffer every read waits for a write anyway.
	if hint > 0 && hint < 2*streamMinBufferSize {
		return copyStreamDirect(writer, reader)
	}
	geom, ok := acquireStreamGeometryFor(hint)
	if !ok {
		// Budget exhausted even at the minimum geometry: copy straight through
		// with one small buffer instead of failing the playback.
		return copyStreamDirect(writer, reader)
	}
	defer releaseStreamBytes(geom.bytes())
	if geom.depth == 1 {
		return copyStreamDirect(writer, reader)
	}
	return copyStreamPipelinedGeom(writer, reader, geom)
}

func copyStreamPipelinedGeom(writer *bodyCopyWriter, reader *bodyCopyReader, geom streamGeometry) (int64, error, error) {
	pool := streamPoolFor(geom.size)
	free := make(chan []byte, geom.depth)
	// Let the first read begin without waiting for all buffers to allocate.
	for i := 0; i < geom.depth; i++ {
		free <- nil
	}
	chunks := make(chan streamChunk, geom.depth)
	stop := make(chan struct{})
	var stopOnce sync.Once
	signalStop := func() { stopOnce.Do(func() { close(stop) }) }

	go func() {
		defer close(chunks)
		for {
			var buf []byte
			select {
			case buf = <-free:
			case <-stop:
				return
			}
			if buf == nil {
				buf = pool.get()
			}
			n, err := reader.Read(buf)
			if n == 0 && err == nil {
				// A zero-byte read without an error carries nothing; keep the
				// buffer and try again so we never spin the writer on an empty
				// chunk.
				select {
				case free <- buf:
				case <-stop:
					return
				}
				continue
			}
			select {
			case chunks <- streamChunk{buf: buf, n: n, err: err}:
			case <-stop:
				return
			}
			if err != nil {
				return
			}
		}
	}()

	var written int64
	var readErr, writeErr error
	for chunk := range chunks {
		if writeErr == nil && chunk.n > 0 {
			n, err := writer.Write(chunk.buf[:chunk.n])
			written += int64(n)
			switch {
			case err != nil:
				writeErr = err
				// Unblock the reader goroutine: it is most likely parked inside
				// res.Body.Read on a slow upstream, and the only thing that will
				// wake it is cancelling the request. Without this the buffer
				// reservation is held for up to two minutes per aborted stream.
				reader.abortRead()
				signalStop()
			case n != chunk.n:
				writeErr = io.ErrShortWrite
				reader.abortRead()
				signalStop()
			}
		}
		if readErr == nil && chunk.err != nil {
			readErr = chunk.err
		}
		// Hand the buffer back to the reader loop. Returning it straight to the
		// pool would starve `free` after `depth` chunks and park the reader
		// goroutine forever -- the buffers are only recyclable once both sides
		// are done.
		select {
		case free <- chunk.buf:
		case <-stop:
		}
	}
	// Both sides are done: move whatever is left in the ring back to the pool.
	for {
		select {
		case buf := <-free:
			pool.put(buf)
		default:
			return written, readErr, writeErr
		}
	}
}

// copyStreamDirect uses one minimum-size chunk without read-ahead for
// short responses or when the budget cannot host two buffers.
func copyStreamDirect(writer *bodyCopyWriter, reader *bodyCopyReader) (int64, error, error) {
	pool := streamPoolFor(streamMinBufferSize)
	buf := pool.get()
	defer pool.put(buf)
	var written int64
	for {
		n, readErr := reader.Read(buf)
		if n > 0 {
			writtenNow, writeErr := writer.Write(buf[:n])
			written += int64(writtenNow)
			if writeErr != nil {
				return written, readErr, writeErr
			}
			if writtenNow != n {
				return written, readErr, io.ErrShortWrite
			}
		}
		if readErr != nil {
			return written, readErr, nil
		}
	}
}
