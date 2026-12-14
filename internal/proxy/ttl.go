package proxy

import (
	"os"
	"strconv"
	"sync"
	"time"

	"embyproxy/internal/memlimit"
)

type ttlMap struct {
	mu sync.RWMutex
	m  map[string]ttlEntry
	// limit caps the entry count. Three of these maps live for the process
	// lifetime (line bans, progress throttling, playback de-duplication), so the
	// cap is the worst-case memory of all three together and is derived from the
	// memory budget: 20k per map on a small box instead of 100k.
	limit int
}

// defaultTTLMapSize is the cap used when neither the env override nor the
// budget provides one.
const defaultTTLMapSize = 100_000

// ttlMapSize resolves the per-map entry cap. PROXY_TTL_MAP_CAP overrides the
// budget-derived value for operators who know their traffic shape.
func ttlMapSize() int {
	if raw := os.Getenv("PROXY_TTL_MAP_CAP"); raw != "" {
		if v, err := strconv.Atoi(raw); err == nil && v > 0 {
			return v
		}
	}
	return memlimit.Current().TTLMapCapacity()
}

type ttlEntry struct {
	value any
	exp   time.Time
}

func newTTLMap() *ttlMap {
	return &ttlMap{m: map[string]ttlEntry{}, limit: ttlMapSize()}
}

func (m *ttlMap) Set(key string, value any, ttl time.Duration) {
	now := time.Now()
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, exists := m.m[key]; !exists && len(m.m) >= m.limit {
		m.cleanupLocked(now)
	}
	if _, exists := m.m[key]; !exists && len(m.m) >= m.limit {
		return
	}
	m.m[key] = ttlEntry{value: value, exp: now.Add(ttl)}
}

func (m *ttlMap) Get(key string) (any, bool) {
	now := time.Now()
	m.mu.RLock()
	entry, ok := m.m[key]
	if !ok {
		m.mu.RUnlock()
		return nil, false
	}
	if !now.After(entry.exp) {
		m.mu.RUnlock()
		return entry.value, true
	}
	m.mu.RUnlock()

	m.mu.Lock()
	defer m.mu.Unlock()
	current, ok := m.m[key]
	if !ok {
		return nil, false
	}
	if time.Now().After(current.exp) {
		delete(m.m, key)
		return nil, false
	}
	return current.value, true
}

func (m *ttlMap) Delete(key string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.m, key)
}

func (m *ttlMap) DeletePrefix(prefix string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for key := range m.m {
		if len(key) >= len(prefix) && key[:len(prefix)] == prefix {
			delete(m.m, key)
		}
	}
}

func (m *ttlMap) Cleanup() {
	m.mu.Lock()
	defer m.mu.Unlock()
	now := time.Now()
	m.cleanupLocked(now)
}

func (m *ttlMap) cleanupLocked(now time.Time) {
	for key, entry := range m.m {
		if now.After(entry.exp) {
			delete(m.m, key)
		}
	}
}
