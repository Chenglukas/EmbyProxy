package proxy

import (
	"container/list"
	"crypto/sha256"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"embyproxy/internal/memlimit"
)

const (
	hotPageSize = 64 << 10
	hotHead     = 4 << 20
	hotTail     = 2 << 20
	hotSeek     = 1 << 20
	hotTTL      = 5 * time.Minute
)

type hotKey [sha256.Size]byte
type hotVersion struct {
	etag string
	size int64
	url  hotKey
}
type hotAsset struct {
	version hotVersion
	pages   map[int64]*list.Element
}
type hotPage struct {
	key     hotKey
	index   int64
	lo, hi  int
	touched time.Time
	data    []byte
}
type hotCache struct {
	mu     sync.Mutex
	limit  int
	assets map[hotKey]*hotAsset
	lru    list.List
}

func newHotCache() *hotCache {
	mb := min(int64(64), memlimit.Current().Total>>26)
	if raw := strings.TrimSpace(os.Getenv("PROXY_HOT_CACHE_MB")); raw != "" {
		n, err := strconv.ParseInt(raw, 10, 32)
		if err != nil || n <= 0 {
			return nil
		}
		mb = min(n, 256)
	}
	if mb <= 0 {
		return nil
	}
	return &hotCache{limit: int(mb) * ((1 << 20) / hotPageSize), assets: make(map[hotKey]*hotAsset)}
}

func (c *hotCache) remove(e *list.Element) *hotPage {
	p := c.lru.Remove(e).(*hotPage)
	a := c.assets[p.key]
	delete(a.pages, p.index)
	if len(a.pages) == 0 {
		delete(c.assets, p.key)
	}
	return p
}

func (c *hotCache) cleanup(now time.Time) {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	for e := c.lru.Back(); e != nil && now.Sub(e.Value.(*hotPage).touched) >= hotTTL; e = c.lru.Back() {
		c.remove(e)
	}
}

func (c *hotCache) invalidate(key hotKey, version hotVersion) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if a := c.assets[key]; a != nil && a.version == version {
		for _, e := range a.pages {
			c.remove(e)
		}
	}
}

// Never mark gaps valid. A disjoint read within a page replaces the old span.
func (c *hotCache) put(key hotKey, v hotVersion, pos int64, b []byte) {
	for len(b) > 0 {
		index, lo := pos/hotPageSize, int(pos%hotPageSize)
		n := min(len(b), hotPageSize-lo)
		hi := lo + n
		c.mu.Lock()
		a := c.assets[key]
		if a != nil && a.version != v {
			for _, e := range a.pages {
				c.remove(e)
			}
			a = nil
		}
		if a == nil {
			a = &hotAsset{version: v, pages: make(map[int64]*list.Element)}
		}
		e := a.pages[index]
		if e == nil {
			var p *hotPage
			if c.lru.Len() >= c.limit {
				p = c.remove(c.lru.Back())
			} else {
				p = &hotPage{data: make([]byte, hotPageSize)}
			}
			p.key, p.index, p.lo, p.hi = key, index, lo, hi
			e = c.lru.PushFront(p)
			a.pages[index] = e
			c.assets[key] = a
		}
		p := e.Value.(*hotPage)
		if time.Since(p.touched) >= hotTTL || hi < p.lo || lo > p.hi {
			p.lo, p.hi = lo, hi
		} else {
			p.lo, p.hi = min(lo, p.lo), max(hi, p.hi)
		}
		copy(p.data[lo:hi], b[:n])
		p.touched = time.Now()
		c.lru.MoveToFront(e)
		c.mu.Unlock()
		pos += int64(n)
		b = b[n:]
	}
}

type hotPrefix struct {
	version    hotVersion
	start, end int64
	data       []byte
}

// Copy out under the lock so eviction can reuse pages even with slow clients.
// A snapshot borrows from the in-flight stream budget until read or closed.
func (c *hotCache) prefix(key hotKey, rg string) *hotPrefix {
	c.mu.Lock()
	defer c.mu.Unlock()
	a := c.assets[key]
	if a == nil {
		return nil
	}
	start, end, ok := hotRange(rg, a.version.size)
	if !ok {
		return nil
	}
	now := time.Now()
	pos := start
	var parts [][]byte
	// Always fetch at least one byte, including for a fully cached range.
	for pos < end && pos-start < hotHead {
		e := a.pages[pos/hotPageSize]
		if e == nil {
			break
		}
		p := e.Value.(*hotPage)
		lo := int(pos % hotPageSize)
		if now.Sub(p.touched) >= hotTTL || lo < p.lo || lo >= p.hi {
			break
		}
		n := min(int64(p.hi-lo), end-pos, hotHead-(pos-start))
		parts = append(parts, p.data[lo:lo+int(n)])
		pos += n
		p.touched = now
		c.lru.MoveToFront(e)
	}
	if pos == start || !reserveStreamBytes(pos-start) {
		return nil
	}
	data := make([]byte, 0, int(pos-start))
	for _, p := range parts {
		data = append(data, p...)
	}
	return &hotPrefix{a.version, start, end, data}
}
