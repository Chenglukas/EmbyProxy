package keepalive

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"embyproxy/internal/storage"
)

// fakeEmby is a minimal Emby server: authenticate, item listing, the three
// session endpoints and one check-in URL.
type fakeEmby struct {
	mu sync.Mutex

	loginCode    int
	itemsCode    int
	playingCode  int
	progressCode int
	stoppedCode  int
	checkinCode  int
	checkinBody  string

	items     []map[string]any
	loginBody string

	calls             []string
	progressPositions []int64
	playSessionIDs    []string
	lastAuthHeader    string
	lastUserAgent     string

	loginGate chan struct{} // when non-nil, authenticate blocks until closed
	entered   chan struct{} // signalled when authenticate starts blocking
	delay     time.Duration
}

func (f *fakeEmby) set(mutate func(*fakeEmby)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	mutate(f)
}

func (f *fakeEmby) count(prefix string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	n := 0
	for _, call := range f.calls {
		if strings.HasPrefix(call, prefix) {
			n++
		}
	}
	return n
}

func (f *fakeEmby) handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/Users/AuthenticateByName", func(w http.ResponseWriter, r *http.Request) {
		body := make([]byte, 4096)
		n, _ := r.Body.Read(body)
		f.mu.Lock()
		f.calls = append(f.calls, "login")
		f.loginBody = string(body[:n])
		f.lastAuthHeader = r.Header.Get("X-Emby-Authorization")
		f.lastUserAgent = r.Header.Get("User-Agent")
		code := f.loginCode
		gate, entered, delay := f.loginGate, f.entered, f.delay
		f.mu.Unlock()
		if delay > 0 {
			time.Sleep(delay)
		}
		if gate != nil {
			if entered != nil {
				close(entered)
			}
			<-gate
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(code)
		if code == http.StatusOK {
			_, _ = w.Write([]byte(`{"AccessToken":"tok-123","User":{"Id":"u1"}}`))
			return
		}
		_, _ = w.Write([]byte(`{"error":"login rejected because the upstream said no"}`))
	})
	mux.HandleFunc("/Items", func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		f.calls = append(f.calls, "items")
		code := f.itemsCode
		items := f.items
		f.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(code)
		_ = json.NewEncoder(w).Encode(map[string]any{"Items": items, "TotalRecordCount": len(items)})
	})
	mux.HandleFunc("/Sessions/Playing", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			PlaySessionId string `json:"PlaySessionId"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		f.mu.Lock()
		f.calls = append(f.calls, "playing")
		f.playSessionIDs = append(f.playSessionIDs, body.PlaySessionId)
		code := f.playingCode
		f.mu.Unlock()
		w.WriteHeader(code)
		if code != http.StatusOK {
			_, _ = w.Write([]byte(`{"error":"session start rejected"}`))
		}
	})
	mux.HandleFunc("/Sessions/Playing/Progress", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			PositionTicks int64  `json:"PositionTicks"`
			PlaySessionId string `json:"PlaySessionId"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		f.mu.Lock()
		f.calls = append(f.calls, "progress")
		f.progressPositions = append(f.progressPositions, body.PositionTicks)
		f.playSessionIDs = append(f.playSessionIDs, body.PlaySessionId)
		code := f.progressCode
		f.mu.Unlock()
		w.WriteHeader(code)
	})
	mux.HandleFunc("/Sessions/Playing/Stopped", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			PlaySessionId string `json:"PlaySessionId"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		f.mu.Lock()
		f.calls = append(f.calls, "stopped")
		f.playSessionIDs = append(f.playSessionIDs, body.PlaySessionId)
		code := f.stoppedCode
		f.mu.Unlock()
		w.WriteHeader(code)
	})
	mux.HandleFunc("/checkin", func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		f.calls = append(f.calls, "checkin")
		code, body := f.checkinCode, f.checkinBody
		f.mu.Unlock()
		w.WriteHeader(code)
		_, _ = w.Write([]byte(body))
	})
	return mux
}

func newFake(t *testing.T) (*fakeEmby, *httptest.Server) {
	t.Helper()
	fake := &fakeEmby{
		loginCode:    http.StatusOK,
		itemsCode:    http.StatusOK,
		playingCode:  http.StatusOK,
		progressCode: http.StatusOK,
		stoppedCode:  http.StatusOK,
		checkinCode:  http.StatusOK,
		checkinBody:  "签到成功",
		items: []map[string]any{
			{"Id": "item-1", "Name": "Demo", "RunTimeTicks": int64(600 * ticksPerSecond)},
			{"Id": "item-2", "Name": "Other", "RunTimeTicks": int64(600 * ticksPerSecond)},
		},
	}
	srv := httptest.NewServer(fake.handler())
	t.Cleanup(srv.Close)
	return fake, srv
}

func newRunner(t *testing.T) (*Runner, *storage.Store) {
	t.Helper()
	store, err := storage.New(filepath.Join(t.TempDir(), "keepalive.db"))
	if err != nil {
		t.Fatalf("storage.New: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })
	r := New(store, nil)
	// One "second" of playback per 5ms keeps play tests instant while the code
	// path (10 progress seconds per report) stays identical to production.
	r.unit = 5 * time.Millisecond
	// No async-UserData grace period in tests: the fake either records the play
	// or it does not, and waiting 1.5s per test buys nothing.
	r.verifyDelay = 0
	return r, store
}

func testNode(target string) storage.Node {
	return storage.Node{
		Name:          "node1",
		Target:        target,
		KeepaliveUser: "alice",
		KeepalivePass: "s3cret",
	}
}

func stateOf(t *testing.T, store *storage.Store, node, ruleID string) storage.KeepaliveRuleState {
	t.Helper()
	states, err := store.ListKeepaliveRuleStates(context.Background())
	if err != nil {
		t.Fatalf("ListKeepaliveRuleStates: %v", err)
	}
	return states[StateKey(node, ruleID)]
}

func TestLoginSuccess(t *testing.T) {
	fake, srv := newFake(t)
	r, store := newRunner(t)
	rule := storage.KeepaliveRule{ID: "r-login", Kind: storage.KeepaliveKindLogin, Enabled: true}

	detail, err := r.RunRule(context.Background(), testNode(srv.URL), rule)
	if err != nil {
		t.Fatalf("RunRule: %v", err)
	}
	if !strings.HasPrefix(detail, "登录成功") {
		t.Fatalf("detail = %q, want 登录成功 prefix", detail)
	}
	if !strings.Contains(fake.loginBody, `"alice"`) || !strings.Contains(fake.loginBody, `"s3cret"`) {
		t.Fatalf("login body missing credentials: %s", fake.loginBody)
	}
	if !strings.Contains(fake.lastAuthHeader, `DeviceId="keepalive-node1"`) {
		t.Fatalf("auth header = %q", fake.lastAuthHeader)
	}
	if !strings.Contains(fake.lastUserAgent, "Emby/4.8.0") {
		t.Fatalf("user agent = %q", fake.lastUserAgent)
	}
	st := stateOf(t, store, "node1", "r-login")
	if st.LastStatus != StatusOK || st.LastRunTS == 0 {
		t.Fatalf("state = %+v", st)
	}
	if !strings.HasPrefix(st.LastDetail, "登录成功") {
		t.Fatalf("state detail = %q", st.LastDetail)
	}
}

func TestLoginServerErrorRecordsFailure(t *testing.T) {
	fake, srv := newFake(t)
	fake.set(func(f *fakeEmby) { f.loginCode = http.StatusInternalServerError })
	r, store := newRunner(t)
	rule := storage.KeepaliveRule{ID: "r-login", Kind: storage.KeepaliveKindLogin, Enabled: true}

	_, err := r.RunRule(context.Background(), testNode(srv.URL), rule)
	if err == nil {
		t.Fatal("expected error on 500")
	}
	if !strings.Contains(err.Error(), "HTTP 500") {
		t.Fatalf("error = %v", err)
	}
	if !strings.Contains(err.Error(), "login rejected") {
		t.Fatalf("error should carry the body excerpt: %v", err)
	}
	st := stateOf(t, store, "node1", "r-login")
	if st.LastStatus != StatusFailed {
		t.Fatalf("status = %q", st.LastStatus)
	}
	if !strings.Contains(st.LastError, "HTTP 500") {
		t.Fatalf("lastError = %q", st.LastError)
	}
}

func TestLoginMissingCredentials(t *testing.T) {
	_, srv := newFake(t)
	r, _ := newRunner(t)
	node := storage.Node{Name: "node1", Target: srv.URL}
	_, err := r.RunRule(context.Background(), node, storage.KeepaliveRule{ID: "r", Kind: storage.KeepaliveKindLogin, Enabled: true})
	if err == nil || !strings.Contains(err.Error(), "账号或密码") {
		t.Fatalf("err = %v", err)
	}
}

func TestPlaySuccessUsesItemAndReportsProgress(t *testing.T) {
	fake, srv := newFake(t)
	r, store := newRunner(t)
	rule := storage.KeepaliveRule{
		ID: "r-play", Kind: storage.KeepaliveKindPlay, Enabled: true,
		PlaySeconds: 12, // crosses the 10s progress boundary exactly once
	}

	detail, err := r.RunRule(context.Background(), testNode(srv.URL), rule)
	if err != nil {
		t.Fatalf("RunRule: %v", err)
	}
	if !strings.Contains(detail, "播放 12 秒完成") || !strings.Contains(detail, "item-1") {
		t.Fatalf("detail = %q", detail)
	}
	if got := fake.count("playing"); got != 1 {
		t.Fatalf("playing calls = %d", got)
	}
	if got := fake.count("progress"); got != 1 {
		t.Fatalf("progress calls = %d", got)
	}
	if got := fake.count("stopped"); got != 1 {
		t.Fatalf("stopped calls = %d", got)
	}
	fake.mu.Lock()
	position := fake.progressPositions[0]
	sessionIDs := append([]string(nil), fake.playSessionIDs...)
	fake.mu.Unlock()
	if position != 10*ticksPerSecond {
		t.Fatalf("progress position = %d, want %d", position, int64(10*ticksPerSecond))
	}
	if len(sessionIDs) != 3 {
		t.Fatalf("playback reports with PlaySessionId = %d, want 3", len(sessionIDs))
	}
	for i, id := range sessionIDs {
		if strings.TrimSpace(id) == "" {
			t.Fatalf("playback report %d has empty PlaySessionId", i)
		}
		if id != sessionIDs[0] {
			t.Fatalf("playback report %d PlaySessionId = %q, want %q", i, id, sessionIDs[0])
		}
	}
	st := stateOf(t, store, "node1", "r-play")
	if st.LastStatus != StatusOK {
		t.Fatalf("state = %+v", st)
	}
}

func TestPlaySuccessWithExplicitItemSkipsListing(t *testing.T) {
	fake, srv := newFake(t)
	r, _ := newRunner(t)
	rule := storage.KeepaliveRule{
		ID: "r-play", Kind: storage.KeepaliveKindPlay, Enabled: true,
		PlaySeconds: 5, ItemID: "manual-item",
	}
	detail, err := r.RunRule(context.Background(), testNode(srv.URL), rule)
	if err != nil {
		t.Fatalf("RunRule: %v", err)
	}
	if got := fake.count("items"); got != 0 {
		t.Fatalf("items listing calls = %d, want 0", got)
	}
	if !strings.Contains(detail, "manual-item") {
		t.Fatalf("detail = %q", detail)
	}
}

func TestPlayEmptyLibraryFails(t *testing.T) {
	fake, srv := newFake(t)
	fake.set(func(f *fakeEmby) { f.items = nil })
	r, store := newRunner(t)
	rule := storage.KeepaliveRule{ID: "r-play", Kind: storage.KeepaliveKindPlay, Enabled: true, PlaySeconds: 5}

	_, err := r.RunRule(context.Background(), testNode(srv.URL), rule)
	if err == nil || !strings.Contains(err.Error(), "没有可播放") {
		t.Fatalf("err = %v", err)
	}
	if st := stateOf(t, store, "node1", "r-play"); st.LastStatus != StatusFailed {
		t.Fatalf("state = %+v", st)
	}
}

func TestPlaySessionStartFailureStops(t *testing.T) {
	fake, srv := newFake(t)
	fake.set(func(f *fakeEmby) { f.playingCode = http.StatusInternalServerError })
	r, _ := newRunner(t)
	rule := storage.KeepaliveRule{ID: "r-play", Kind: storage.KeepaliveKindPlay, Enabled: true, PlaySeconds: 20}

	_, err := r.RunRule(context.Background(), testNode(srv.URL), rule)
	if err == nil || !strings.Contains(err.Error(), "开始播放返回 HTTP 500") {
		t.Fatalf("err = %v", err)
	}
	if got := fake.count("progress"); got != 0 {
		t.Fatalf("progress calls = %d", got)
	}
}

func TestPlayProgressFailureStops(t *testing.T) {
	fake, srv := newFake(t)
	fake.set(func(f *fakeEmby) { f.progressCode = http.StatusForbidden })
	r, _ := newRunner(t)
	rule := storage.KeepaliveRule{ID: "r-play", Kind: storage.KeepaliveKindPlay, Enabled: true, PlaySeconds: 12}

	_, err := r.RunRule(context.Background(), testNode(srv.URL), rule)
	if err == nil || !strings.Contains(err.Error(), "上报播放进度返回 HTTP 403") {
		t.Fatalf("err = %v", err)
	}
	// Best effort stop so the session does not linger upstream.
	if got := fake.count("stopped"); got != 1 {
		t.Fatalf("stopped calls = %d", got)
	}
}

func TestCheckinSuccess(t *testing.T) {
	fake, srv := newFake(t)
	r, store := newRunner(t)
	rule := storage.KeepaliveRule{ID: "r-check", Kind: storage.KeepaliveKindCheckin, Enabled: true, URL: srv.URL + "/checkin", ExpectKeyword: "签到成功"}

	detail, err := r.RunRule(context.Background(), testNode(srv.URL), rule)
	if err != nil {
		t.Fatalf("RunRule: %v", err)
	}
	if detail != "签到成功（HTTP 200）" {
		t.Fatalf("detail = %q", detail)
	}
	if got := fake.count("checkin"); got != 1 {
		t.Fatalf("checkin calls = %d", got)
	}
	if st := stateOf(t, store, "node1", "r-check"); st.LastStatus != StatusOK {
		t.Fatalf("state = %+v", st)
	}
}

func TestCheckinKeywordMismatch(t *testing.T) {
	_, srv := newFake(t)
	r, store := newRunner(t)
	rule := storage.KeepaliveRule{ID: "r-check", Kind: storage.KeepaliveKindCheckin, Enabled: true, URL: srv.URL + "/checkin", ExpectKeyword: "已签到"}

	_, err := r.RunRule(context.Background(), testNode(srv.URL), rule)
	if err == nil || !strings.Contains(err.Error(), "未包含关键词") {
		t.Fatalf("err = %v", err)
	}
	if st := stateOf(t, store, "node1", "r-check"); st.LastStatus != StatusFailed {
		t.Fatalf("state = %+v", st)
	}
}

func TestCheckinServerError(t *testing.T) {
	fake, srv := newFake(t)
	fake.set(func(f *fakeEmby) { f.checkinCode = http.StatusBadGateway; f.checkinBody = "upstream down" })
	r, _ := newRunner(t)
	rule := storage.KeepaliveRule{ID: "r-check", Kind: storage.KeepaliveKindCheckin, Enabled: true, URL: srv.URL + "/checkin"}

	_, err := r.RunRule(context.Background(), testNode(srv.URL), rule)
	if err == nil || !strings.Contains(err.Error(), "HTTP 502") || !strings.Contains(err.Error(), "upstream down") {
		t.Fatalf("err = %v", err)
	}
}

func TestCheckinEmptyURLIsSkipped(t *testing.T) {
	_, srv := newFake(t)
	r, store := newRunner(t)
	rule := storage.KeepaliveRule{ID: "r-check", Kind: storage.KeepaliveKindCheckin, Enabled: true}

	detail, err := r.RunRule(context.Background(), testNode(srv.URL), rule)
	if err != nil {
		t.Fatalf("skipped rule should not error: %v", err)
	}
	if !strings.Contains(detail, "已跳过") {
		t.Fatalf("detail = %q", detail)
	}
	if st := stateOf(t, store, "node1", "r-check"); st.LastStatus != StatusSkipped {
		t.Fatalf("state = %+v", st)
	}
}

func TestCheckinTimeout(t *testing.T) {
	fake, srv := newFake(t)
	fake.set(func(f *fakeEmby) { f.delay = 300 * time.Millisecond })
	r, store := newRunner(t)
	r.client = &http.Client{Timeout: 50 * time.Millisecond}
	rule := storage.KeepaliveRule{ID: "r-login", Kind: storage.KeepaliveKindLogin, Enabled: true}

	_, err := r.RunRule(context.Background(), testNode(srv.URL), rule)
	if err == nil || !strings.Contains(err.Error(), "登录请求失败") {
		t.Fatalf("err = %v", err)
	}
	if st := stateOf(t, store, "node1", "r-login"); st.LastStatus != StatusFailed {
		t.Fatalf("state = %+v", st)
	}
}

func TestConcurrentRunIsRejected(t *testing.T) {
	fake, srv := newFake(t)
	gate := make(chan struct{})
	entered := make(chan struct{})
	fake.set(func(f *fakeEmby) {
		f.loginGate = gate
		f.entered = entered
	})
	r, _ := newRunner(t)
	rule := storage.KeepaliveRule{ID: "r-login", Kind: storage.KeepaliveKindLogin, Enabled: true}
	node := testNode(srv.URL)

	done := make(chan error, 1)
	go func() {
		_, err := r.RunRule(context.Background(), node, rule)
		done <- err
	}()
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		close(gate)
		t.Fatal("first run never reached the upstream")
	}

	if _, err := r.RunRule(context.Background(), node, rule); err != ErrRuleRunning {
		close(gate)
		t.Fatalf("second run err = %v, want ErrRuleRunning", err)
	}
	close(gate)
	if err := <-done; err != nil {
		t.Fatalf("first run: %v", err)
	}
	if got := fake.count("login"); got != 1 {
		t.Fatalf("login calls = %d, want 1", got)
	}
}

func TestRunNodeRunsEveryRule(t *testing.T) {
	fake, srv := newFake(t)
	r, store := newRunner(t)
	node := testNode(srv.URL)
	node.KeepaliveRules = []storage.KeepaliveRule{
		{ID: "a", Kind: storage.KeepaliveKindLogin, Enabled: true},
		{ID: "b", Kind: storage.KeepaliveKindCheckin, Enabled: false, URL: srv.URL + "/checkin"},
	}
	if err := store.SaveNode(context.Background(), "admin", node); err != nil {
		t.Fatalf("SaveNode: %v", err)
	}

	results := r.RunNode(context.Background(), "node1")
	if len(results) != 2 {
		t.Fatalf("results = %+v", results)
	}
	for _, res := range results {
		if res.Status != StatusOK {
			t.Fatalf("result = %+v", res)
		}
	}
	if fake.count("login") != 1 || fake.count("checkin") != 1 {
		t.Fatalf("calls = %v", fake.calls)
	}

	missing := r.RunNode(context.Background(), "nope")
	if len(missing) != 1 || missing[0].Status != StatusFailed {
		t.Fatalf("missing node = %+v", missing)
	}
}

func TestTickRunsOnceThenSkipsWithinPeriod(t *testing.T) {
	fake, srv := newFake(t)
	r, store := newRunner(t)
	fixed := time.Date(2026, 3, 10, 9, 0, 0, 0, time.Local)
	r.now = func() time.Time { return fixed }

	node := testNode(srv.URL)
	node.KeepaliveRules = []storage.KeepaliveRule{
		{ID: "a", Kind: storage.KeepaliveKindLogin, Enabled: true, EveryDays: 1, At: "08:00"},
	}
	if err := store.SaveNode(context.Background(), "admin", node); err != nil {
		t.Fatalf("SaveNode: %v", err)
	}

	r.Tick(context.Background())
	if got := fake.count("login"); got != 1 {
		t.Fatalf("first tick login calls = %d", got)
	}
	// The next 30 second tick must not repeat the run.
	r.now = func() time.Time { return fixed.Add(30 * time.Second) }
	r.Tick(context.Background())
	if got := fake.count("login"); got != 1 {
		t.Fatalf("second tick login calls = %d, want 1", got)
	}
	if st := stateOf(t, store, "node1", "a"); st.LastStatus != StatusOK {
		t.Fatalf("state = %+v", st)
	}
}

func TestTickSkipsDisabledAndNotYetDue(t *testing.T) {
	fake, srv := newFake(t)
	r, store := newRunner(t)
	fixed := time.Date(2026, 3, 10, 7, 0, 0, 0, time.Local)
	r.now = func() time.Time { return fixed }

	node := testNode(srv.URL)
	node.KeepaliveRules = []storage.KeepaliveRule{
		{ID: "disabled", Kind: storage.KeepaliveKindLogin, Enabled: false},
		{ID: "later", Kind: storage.KeepaliveKindLogin, Enabled: true, At: "23:00"},
	}
	if err := store.SaveNode(context.Background(), "admin", node); err != nil {
		t.Fatalf("SaveNode: %v", err)
	}
	r.Tick(context.Background())
	if got := fake.count("login"); got != 0 {
		t.Fatalf("login calls = %d, want 0", got)
	}
}
