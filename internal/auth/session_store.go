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

// cloneSessionsLocked copies the table so a mutation can be prepared and
// persisted without holding c.mu across disk I/O.
func cloneSessionsLocked(source map[string]sessionRecord) map[string]sessionRecord {
	out := make(map[string]sessionRecord, len(source)+1)
	for key, record := range source {
		out[key] = record
	}
	return out
}

// writePersistedSessions must be called with persistMu held. That lock orders
// every snapshot-then-write pair: a slower login can never overwrite a newer
// logout/2FA rotation with an older snapshot.
func (c *Checker) writePersistedSessions(snapshot map[string]sessionRecord) error {
	if c == nil || c.store == nil {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), sessionStoreTimeout)
	defer cancel()
	return c.store.KV().Put(ctx, sessionStoreKey, persistedSessions{
		Version:  1,
		Sessions: snapshot,
	})
}

// ClearPersistedSessions drops the stored table, used when the admin password or
// 2FA state changes and every existing session must die with it.
func (c *Checker) ClearPersistedSessions() error {
	if c == nil || c.store == nil {
		return nil
	}
	c.persistMu.Lock()
	defer c.persistMu.Unlock()
	ctx, cancel := context.WithTimeout(context.Background(), sessionStoreTimeout)
	defer cancel()
	if err := c.store.KV().Delete(ctx, sessionStoreKey); err != nil {
		return err
	}
	c.mu.Lock()
	c.sessions = map[string]sessionRecord{}
	c.setups = map[string]pendingSetup{}
	c.mu.Unlock()
	return nil
}
