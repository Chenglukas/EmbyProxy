package identity

import (
	"net/url"
	"strings"
	"time"
)

const (
	// Client-declared device IDs are attacker-controlled. Keep the learned
	// table bounded so a user can send unlimited unique IDs with successful
	// requests without growing process memory forever.
	maxSourceDeviceIDLength = 256
	maxKnownSourcesPerNode  = 2048
	maxKnownNodes           = 512
	knownSourceTTL          = 7 * 24 * time.Hour
)

type knownSourceDevices struct {
	sources  map[string]time.Time
	derived  map[string]time.Time
	lastUsed time.Time
}

func (m *Manager) rememberSourceDerivedLocked(known *knownSourceDevices, source string, now time.Time) {
	for _, profile := range Profiles {
		known.derived[formatDeviceID(profile, deviceHash(profile.Key, source))] = now
	}
}

func (m *Manager) forgetSourceDerivedLocked(known *knownSourceDevices, source string) {
	for _, profile := range Profiles {
		delete(known.derived, formatDeviceID(profile, deviceHash(profile.Key, source)))
	}
}

func pruneKnownSources(known *knownSourceDevices, now time.Time) {
	if known == nil {
		return
	}
	cutoff := now.Add(-knownSourceTTL)
	for source, seen := range known.sources {
		if seen.Before(cutoff) {
			delete(known.sources, source)
			for _, profile := range Profiles {
				delete(known.derived, formatDeviceID(profile, deviceHash(profile.Key, source)))
			}
		}
	}
	for derived, seen := range known.derived {
		if seen.Before(cutoff) {
			delete(known.derived, derived)
		}
	}
}

// RememberSourceDevice records a source explicitly declared by a successful
// node request. Multiple devices can share a token; tokens are not device keys.
// Records live only in this manager's memory and must be learned again after
// a restart. The node key excludes the upstream line and impersonation profile.
func (m *Manager) RememberSourceDevice(node, source string) {
	node = strings.ToLower(strings.TrimSpace(node))
	source = normalizeSourceDeviceID(source)
	if m == nil || source == "" || node == "" {
		return
	}
	now := time.Now()
	m.knownMu.Lock()
	defer m.knownMu.Unlock()
	if m.knownDevices == nil {
		m.knownDevices = map[string]*knownSourceDevices{}
	}
	known := m.knownDevices[node]
	if known == nil {
		if len(m.knownDevices) >= maxKnownNodes {
			var oldestNode string
			var oldest time.Time
			for candidate, entry := range m.knownDevices {
				if oldestNode == "" || entry.lastUsed.Before(oldest) {
					oldestNode, oldest = candidate, entry.lastUsed
				}
			}
			if oldestNode != "" {
				delete(m.knownDevices, oldestNode)
			}
		}
		known = &knownSourceDevices{
			sources: map[string]time.Time{},
			derived: map[string]time.Time{},
		}
		m.knownDevices[node] = known
	}
	pruneKnownSources(known, now)
	known.lastUsed = now
	if _, exists := known.sources[source]; !exists {
		if len(known.sources) >= maxKnownSourcesPerNode {
			var oldestSource string
			var oldest time.Time
			for candidate, seen := range known.sources {
				if oldestSource == "" || seen.Before(oldest) {
					oldestSource, oldest = candidate, seen
				}
			}
			if oldestSource != "" {
				delete(known.sources, oldestSource)
				m.forgetSourceDerivedLocked(known, oldestSource)
			}
		}
	}
	known.sources[source] = now
	m.rememberSourceDerivedLocked(known, source, now)
}

// KnownStreamSource returns a previously declared source matching the first
// nonblank bare DeviceId in a stream URL. Callers must use this only for node
// streams without an explicit source identity, not raw/external URLs or APIs.
// Derived and persisted shared IDs take precedence over source matches to
// prevent double hashing, including IDs from a different identity profile.
func (m *Manager) KnownStreamSource(node string, u *url.URL) (string, error) {
	params, err := orderedQueryParams(u)
	if err != nil {
		return "", err
	}
	_, value := firstQueryParam(params, "deviceid")
	candidate := normalizeSourceDeviceID(value)
	node = strings.ToLower(strings.TrimSpace(node))
	if m == nil || candidate == "" || node == "" {
		return "", nil
	}
	// A shared ID may have been echoed by a client as its declared source.
	// Preserve it even after the node switches back to per-source identities.
	m.mu.Lock()
	for _, state := range m.profiles {
		if candidate == normalizeSourceDeviceID(state.DeviceID) {
			m.mu.Unlock()
			return "", nil
		}
	}
	m.mu.Unlock()
	now := time.Now()
	cutoff := now.Add(-knownSourceTTL)
	m.knownMu.RLock()
	defer m.knownMu.RUnlock()
	known := m.knownDevices[node]
	if known == nil {
		return "", nil
	}
	if _, isDerived := known.derived[candidate]; isDerived {
		return "", nil
	}
	seen, exists := known.sources[candidate]
	if !exists || seen.Before(cutoff) {
		return "", nil
	}
	return candidate, nil
}
