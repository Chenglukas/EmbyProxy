package keepalive

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"embyproxy/internal/storage"
)

// fakeUserData serves the "did the server actually record this play?" endpoint
// (GET /Users/{uid}/Items?Ids=…&Fields=UserData) on top of the standard fake.
// count answers how many times it was hit, so a disabled verification can be
// proven to skip the read entirely.
type fakeUserData struct {
	mu      sync.Mutex
	play    int
	played  bool
	posTick int64
	calls   int
	code    int
	// beforePlay is what the *first* read (the pre-play snapshot) reports, so a
	// test can model an upstream copy that goes backwards.
	beforePlay int
	// failFirst makes only the pre-play snapshot fail. Without a baseline, a
	// later non-zero PlayCount must not be mistaken for "this session was
	// recorded".
	failFirst bool
}

func (f *fakeUserData) set(mutate func(*fakeUserData)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	mutate(f)
}

func (f *fakeUserData) snapshot() (int, bool, int64, int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.play, f.played, f.posTick, f.calls
}

// handler routes the UserData read to the fake and everything else to fakeEmby.
func (f *fakeUserData) handler(t *testing.T, inner http.Handler) http.Handler {
	t.Helper()
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/Users/") && strings.HasSuffix(r.URL.Path, "/Items") &&
			r.URL.Query().Get("Ids") != "" {
			f.mu.Lock()
			f.calls++
			first := f.calls == 1
			before := f.beforePlay
			play, played, pos := f.play, f.played, f.posTick
			code := f.code
			failFirst := f.failFirst
			f.mu.Unlock()
			if first && failFirst {
				w.WriteHeader(http.StatusInternalServerError)
				_, _ = io.WriteString(w, "snapshot unavailable")
				return
			}
			// The first read is the "before" snapshot: the play has not happened
			// yet, so it must look untouched regardless of the configured result.
			if first {
				play, played, pos = before, false, 0
			}
			if code == 0 {
				code = http.StatusOK
			}
			lastPlayed := ""
			if played {
				lastPlayed = "2026-06-08 09:30:00"
			}
			body := fmt.Sprintf(`{"Items":[{"Id":%q,"UserData":{"PlayCount":%d,"Played":%t,"PositionTicks":%d,"LastPlayedDate":%q}}],"TotalRecordCount":1}`,
				r.URL.Query().Get("Ids"), play, played, pos, lastPlayed)
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(code)
			_, _ = io.WriteString(w, body)
			return
		}
		inner.ServeHTTP(w, r)
	})
}

// newVerifyFake wires fakeEmby + the UserData endpoint into one server.
func newVerifyFake(t *testing.T) (*fakeEmby, *fakeUserData, *httptest.Server) {
	t.Helper()
	fake, srv := newFake(t)
	ud := &fakeUserData{}
	wrapped := httptest.NewServer(ud.handler(t, fake.handler()))
	// Re-point the fake at the wrapper: the wrapped server is the one the runner
	// talks to, and fakeEmby itself is transport agnostic.
	srv.Close()
	srv = wrapped
	t.Cleanup(srv.Close)
	return fake, ud, srv
}

// The whole point of the verify switch: a play only counts as a kept account
// when the server's UserData says the play happened.
func TestPlayVerificationPassesWhenUpstreamRecords(t *testing.T) {
	_, ud, srv := newVerifyFake(t)
	ud.set(func(f *fakeUserData) { f.played = true; f.play = 1 })
	r, store := newRunner(t)
	rule := storage.KeepaliveRule{ID: "r-play", Kind: storage.KeepaliveKindPlay, Enabled: true, PlaySeconds: 5}

	detail, err := r.RunRule(context.Background(), testNode(srv.URL), rule)
	if err != nil {
		t.Fatalf("RunRule: %v", err)
	}
	if !strings.Contains(detail, "上游已记账") || !strings.Contains(detail, "播放 1 次") {
		t.Fatalf("detail = %q", detail)
	}
	if _, _, _, calls := ud.snapshot(); calls < 2 {
		t.Fatalf("UserData reads = %d, want at least 2 (before + after)", calls)
	}
	if st := stateOf(t, store, "node1", "r-play"); st.LastStatus != StatusOK {
		t.Fatalf("state = %+v", st)
	}
}

// The upstream answering "nothing changed" is a failed keepalive, not a green
// check mark — that is the whole reason the panel exists.
func TestPlayVerificationFailsWhenUpstreamIgnoresIt(t *testing.T) {
	_, ud, srv := newVerifyFake(t)
	// Default fake state: PlayCount 0, Played false → nothing was recorded.
	r, store := newRunner(t)
	rule := storage.KeepaliveRule{ID: "r-play", Kind: storage.KeepaliveKindPlay, Enabled: true, PlaySeconds: 5}

	detail, err := r.RunRule(context.Background(), testNode(srv.URL), rule)
	if err == nil {
		t.Fatalf("want failure, got detail = %q", detail)
	}
	if !strings.Contains(err.Error(), "上游未记录本次播放") {
		t.Fatalf("err = %v", err)
	}
	if st := stateOf(t, store, "node1", "r-play"); st.LastStatus != StatusFailed {
		t.Fatalf("state = %+v", st)
	}
	if _, _, _, calls := ud.snapshot(); calls < 2 {
		t.Fatalf("UserData reads = %d, want at least 2", calls)
	}
}

// Opting out must skip the extra read and say so, instead of silently reporting
// a success that was never checked.
func TestPlayVerificationDisabledSkipsUserDataRead(t *testing.T) {
	_, ud, srv := newVerifyFake(t)
	r, _ := newRunner(t)
	off := false
	rule := storage.KeepaliveRule{ID: "r-play", Kind: storage.KeepaliveKindPlay, Enabled: true, PlaySeconds: 5, Verify: &off}

	detail, err := r.RunRule(context.Background(), testNode(srv.URL), rule)
	if err != nil {
		t.Fatalf("RunRule: %v", err)
	}
	if !strings.Contains(detail, "未核验上游记账") {
		t.Fatalf("detail = %q", detail)
	}
	if _, _, _, calls := ud.snapshot(); calls != 0 {
		t.Fatalf("UserData reads = %d, want 0 when verification is off", calls)
	}
}

// A UserData endpoint that errors cannot prove anything: the play still counts
// as success, but the detail has to admit the gap (看 "无法核验").
func TestPlayVerificationReadErrorIsReportedNotFatal(t *testing.T) {
	_, ud, srv := newVerifyFake(t)
	ud.set(func(f *fakeUserData) { f.code = http.StatusForbidden })
	r, _ := newRunner(t)
	rule := storage.KeepaliveRule{ID: "r-play", Kind: storage.KeepaliveKindPlay, Enabled: true, PlaySeconds: 5}

	detail, err := r.RunRule(context.Background(), testNode(srv.URL), rule)
	if err != nil {
		t.Fatalf("RunRule: %v", err)
	}
	if !strings.Contains(detail, "无法核验上游记账") {
		t.Fatalf("detail = %q", detail)
	}
}

// Regression: when the pre-play snapshot read fails, the after-read PlayCount is
// just a historical number — not proof that this session was recorded. The play
// stays a success (it was sent), but the detail must admit it could not verify.
func TestPlayVerificationSkipsVerdictWhenBaselineUnavailable(t *testing.T) {
	_, ud, srv := newVerifyFake(t)
	ud.set(func(f *fakeUserData) { f.failFirst = true; f.played = true; f.play = 5 })
	r, _ := newRunner(t)
	rule := storage.KeepaliveRule{ID: "r-play", Kind: storage.KeepaliveKindPlay, Enabled: true, PlaySeconds: 5}

	detail, err := r.RunRule(context.Background(), testNode(srv.URL), rule)
	if err != nil {
		t.Fatalf("RunRule: %v", err)
	}
	if !strings.Contains(detail, "无法核验上游记账") || !strings.Contains(detail, "播放前状态读取失败") {
		t.Fatalf("detail = %q", detail)
	}
	if strings.Contains(detail, "上游已记账") {
		t.Fatalf("false positive verdict without a baseline: %q", detail)
	}
}

// A rollback in UserData (a cache serving an older copy) must never be reported
// as "recorded" — it is the opposite of proof, and the detail has to say so.
func TestPlayVerificationIgnoresRolledBackUserData(t *testing.T) {
	_, ud, srv := newVerifyFake(t)
	// before: PlayCount 5, after: PlayCount 1 → the read went backwards.
	ud.set(func(f *fakeUserData) { f.beforePlay = 5; f.play = 1; f.played = true })
	r, _ := newRunner(t)
	rule := storage.KeepaliveRule{ID: "r-play", Kind: storage.KeepaliveKindPlay, Enabled: true, PlaySeconds: 5}

	detail, err := r.RunRule(context.Background(), testNode(srv.URL), rule)
	if err != nil {
		t.Fatalf("RunRule: %v", err)
	}
	if !strings.Contains(detail, "读出回退") {
		t.Fatalf("detail = %q", detail)
	}
}
