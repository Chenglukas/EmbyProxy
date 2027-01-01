package auth

import (
	"net/http"
	"testing"
	"time"

	"embyproxy/internal/config"
	"embyproxy/internal/storage"
)

func TestSessionSurvivesRestart(t *testing.T) {
	store := newAuthTestStore(t)
	now := time.Date(2026, 7, 12, 12, 0, 0, 0, time.UTC)

	first := NewChecker(config.Config{AdminToken: "strong-admin-token"}, store)
	first.now = func() time.Time { return now }
	session, _, login := first.Login(newAuthRequest(http.MethodPost, "/admin/auth/login"), "strong-admin-token", "")
	if !login.OK {
		t.Fatalf("Login() = %+v", login)
	}
	if !first.Check(requestWithSession(session)).OK {
		t.Fatal("session not accepted before restart")
	}

	// A fresh checker over the same database stands in for a process restart.
	second := NewChecker(config.Config{AdminToken: "strong-admin-token"}, store)
	second.now = func() time.Time { return now }
	if got := second.Check(requestWithSession(session)); !got.OK {
		t.Fatalf("session did not survive restart: %+v", got)
	}

	second.Logout(requestWithSession(session))
	if got := second.Check(requestWithSession(session)); got.OK {
		t.Fatalf("logged-out session still valid after restart: %+v", got)
	}
	third := NewChecker(config.Config{AdminToken: "strong-admin-token"}, store)
	third.now = func() time.Time { return now }
	if got := third.Check(requestWithSession(session)); got.OK {
		t.Fatalf("logout was not persisted, session came back: %+v", got)
	}
}

func TestExpiredSessionIsNotRestored(t *testing.T) {
	store := newAuthTestStore(t)
	now := time.Date(2026, 7, 12, 12, 0, 0, 0, time.UTC)

	first := NewChecker(config.Config{AdminToken: "strong-admin-token"}, store)
	first.now = func() time.Time { return now }
	session, _, login := first.Login(newAuthRequest(http.MethodPost, "/admin/auth/login"), "strong-admin-token", "")
	if !login.OK {
		t.Fatalf("Login() = %+v", login)
	}

	later := now.Add(SessionTTL + time.Minute)
	second := NewChecker(config.Config{AdminToken: "strong-admin-token"}, store)
	second.now = func() time.Time { return later }
	if got := second.Check(requestWithSession(session)); got.OK {
		t.Fatalf("expired session was restored: %+v", got)
	}
}

func TestSessionPersistSkipsNilStore(t *testing.T) {
	// Tests and embedders run without a store; persistence must stay a no-op
	// instead of panicking on the request path.
	checker := NewChecker(config.Config{AdminToken: "strong-admin-token"}, nil)
	session, _, login := checker.Login(newAuthRequest(http.MethodPost, "/admin/auth/login"), "strong-admin-token", "")
	if !login.OK {
		t.Fatalf("Login() = %+v", login)
	}
	if !checker.Check(requestWithSession(session)).OK {
		t.Fatal("in-memory session not accepted without a store")
	}
	checker.Logout(requestWithSession(session))
	if checker.Check(requestWithSession(session)).OK {
		t.Fatal("in-memory logout failed without a store")
	}
	var _ *storage.Store = checker.store
}

func TestLogoutPersistFailureKeepsSessionActive(t *testing.T) {
	store := newAuthTestStore(t)
	checker := NewChecker(config.Config{AdminToken: "strong-admin-token"}, store)
	session, _, login := checker.Login(newAuthRequest(http.MethodPost, "/admin/auth/login"), "strong-admin-token", "")
	if !login.OK {
		t.Fatalf("Login() = %+v", login)
	}
	req := requestWithSession(session)
	// Make the durable write fail. Logout must report the error and must not
	// publish an in-memory revocation that a restart would forget.
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	if err := checker.Logout(req); err == nil {
		t.Fatal("Logout() succeeded while persistence was unavailable")
	}
	if got := checker.Check(req); !got.OK {
		t.Fatalf("session disappeared from memory despite failed persistence: %+v", got)
	}
}
