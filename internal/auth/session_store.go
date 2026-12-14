package auth

import (
	"context"
	"strings"
	"time"
)

// sessionStoreKey is the single KV row that holds the admin session table.
//
// Sessions used to live only in process memory, so every restart logged the
// admin out and left no trace of who had been signed in. They are a handful of
// rows at most, so one JSON blob is cheaper and simpler than a table of its own:
// it is rewritten only on login/logout (never on the request path) and carries
// token hashes, never the bearer tokens themselves.
const sessionStoreKey = "auth:sessions"

const sessionStoreTimeout = 3 * time.Second

type persistedSessions struct {
	Version  int                      `json:"version"`
	Sessions map[string]sessionRecord `json:"sessions"`
}

// ensureSessionsRestored replays the persisted table exactly once per checker,
// on the first call that needs session state. Doing it here instead of in
// NewChecker keeps the constructor free of I/O and lets callers inject a clock
// first (tests rely on that).
func (c *Checker) ensureSessionsRestored() {
	if c == nil {
		return
	}
	c.restoreOnce.Do(c.restoreSessions)
}

// restoreSessions loads the persisted table into memory, dropping anything that
// expired while the process was down. A missing or unreadable row is not an
// error: the checker simply starts with no signed-in admin.
func (c *Checker) restoreSessions() {
	if c == nil || c.store == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), sessionStoreTimeout)
	defer cancel()
	var saved persistedSessions
	ok, err := c.store.KV().GetJSON(ctx, sessionStoreKey, &saved)
	if err != nil || !ok || len(saved.Sessions) == 0 {
		return
	}
	now := c.currentTime()
	c.mu.Lock()
	defer c.mu.Unlock()
	for key, record := range saved.Sessions {
		if strings.TrimSpace(key) == "" || !now.Before(record.ExpiresAt) {
			continue
		}
		c.sessions[key] = record
	}
}

// persistSessions writes the current table to the KV row. Callers pass the
// snapshot taken while the session mutex was held so the sqlite write never
// happens under that lock -- a slow disk must not stall authorization.
func (c *Checker) sessionSnapshot() map[string]sessionRecord {
	if c == nil {
		return nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.sessions) == 0 {
		return map[string]sessionRecord{}
	}
	snapshot := make(map[string]sessionRecord, len(c.sessions))
	for key, record := range c.sessions {
		snapshot[key] = record
	}
	return snapshot
}

func (c *Checker) persistSessionSnapshot(snapshot map[string]sessionRecord) {
	if c == nil || c.store == nil || snapshot == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), sessionStoreTimeout)
	defer cancel()
	_ = c.store.KV().Put(ctx, sessionStoreKey, persistedSessions{
		Version:  1,
		Sessions: snapshot,
	})
}

// persistSessions is the convenience form used by the cold paths (login, logout,
// session rotation): take the snapshot, then write it outside the mutex.
func (c *Checker) persistSessions() {
	c.persistSessionSnapshot(c.sessionSnapshot())
}

// ClearPersistedSessions drops the stored table, used when the admin password or
// 2FA state changes and every existing session must die with it.
func (c *Checker) ClearPersistedSessions() {
	if c == nil || c.store == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), sessionStoreTimeout)
	defer cancel()
	_ = c.store.KV().Delete(ctx, sessionStoreKey)
}
