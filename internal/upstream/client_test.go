package upstream

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"embyproxy/internal/identity"
	"embyproxy/internal/storage"
)

// capturingServer records the headers of every request it answers and serves the
// bodies the tests need: an auth reply, a played page and a resume page.
type capturingServer struct {
	mu      sync.Mutex
	headers []http.Header
	paths   []string
	auth    string
	played  string
	resume  string
}

func (c *capturingServer) snapshot() ([]http.Header, []string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]http.Header, len(c.headers))
	copy(out, c.headers)
	paths := make([]string, len(c.paths))
	copy(paths, c.paths)
	return out, paths
}

func (c *capturingServer) set(mutate func(*capturingServer)) {
	c.mu.Lock()
	defer c.mu.Unlock()
	mutate(c)
}

func (c *capturingServer) handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c.mu.Lock()
		c.headers = append(c.headers, r.Header.Clone())
		c.paths = append(c.paths, r.URL.Path+"?"+r.URL.RawQuery)
		auth, played, resume := c.auth, c.played, c.resume
		c.mu.Unlock()

		w.Header().Set("Content-Type", "application/json")
		switch {
		case strings.Contains(r.URL.Path, "AuthenticateByName"):
			_, _ = w.Write([]byte(auth))
		case strings.HasSuffix(r.URL.Path, "/Resume"):
			_, _ = w.Write([]byte(resume))
		case strings.Contains(r.URL.RawQuery, "Filters=IsPlayed"):
			_, _ = w.Write([]byte(played))
		case strings.Contains(r.URL.Path, "/Items"):
			_, _ = w.Write([]byte(`{"Items":[],"TotalRecordCount":0}`))
		default:
			_, _ = w.Write([]byte(`{}`))
		}
	})
}

const authReply = `{"AccessToken":"tok-1","User":{"Id":"u1","Name":"alice"}}`

func newUpstreamFixture(t *testing.T) (*capturingServer, *httptest.Server) {
	t.Helper()
	cap := &capturingServer{
		auth: authReply,
		played: `{"Items":[{"Id":"p1","Name":"New Movie","Type":"Movie","RunTimeTicks":72000000000,
			"UserData":{"PlayCount":2,"Played":true,"PositionTicks":36000000000,"LastPlayedDate":"2026-06-07 21:10:00"}}],
			"TotalRecordCount":1}`,
		resume: `{"Items":[{"Id":"r1","Name":"Old Show","Type":"Episode","SeriesName":"Old Show","ParentIndexNumber":1,"IndexNumber":3,
			"UserData":{"PlayCount":1,"Played":false,"PositionTicks":9000000000,"LastPlayedDate":"2026-05-01 20:00:00"}}],
			"TotalRecordCount":1}`,
	}
	srv := httptest.NewServer(cap.handler())
	t.Cleanup(srv.Close)
	return cap, srv
}

func testNode(target string) storage.Node {
	return storage.Node{
		Name:                 "node1",
		Target:               target,
		KeepaliveUser:        "alice",
		KeepalivePass:        "s3cret",
		Impersonate:          true,
		ImpersonateProfile:   identity.DefaultProfile,
		SharedDeviceIdentity: true,
	}
}

func newStore(t *testing.T, name string) *storage.Store {
	t.Helper()
	store, err := storage.New(t.TempDir() + "/" + name)
	if err != nil {
		t.Fatalf("storage.New: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })
	return store
}

func parseTestTime(t *testing.T, value string) time.Time {
	t.Helper()
	ts, ok := ParseEmbyTime(value)
	if !ok {
		t.Fatalf("ParseEmbyTime(%q) failed", value)
	}
	return time.UnixMilli(ts)
}

// Every client of a node has to look like the same device: the shared-device
// keepalive strategy (and the operator's "all clients use one DeviceId" rule)
// depends on it.
func TestSharedDeviceIdentityIsStableAcrossClients(t *testing.T) {
	_, srv := newUpstreamFixture(t)
	ids := identity.NewManager(newStore(t, "identity.db"))
	node := testNode(srv.URL)

	first := New(node, ids, srv.Client())
	want := first.Identity()
	if want.DeviceID == "" {
		t.Fatal("client identity has no device id")
	}
	second := New(node, ids, srv.Client())
	if second.Identity().DeviceID != want.DeviceID {
		t.Fatalf("two clients disagree: %q vs %q", want.DeviceID, second.Identity().DeviceID)
	}
	if want.UserAgent == "" || want.ClientName == "" {
		t.Fatalf("identity is incomplete: %+v", want)
	}
}

// The auth header is the caption an Emby server logs; it must carry the shared
// DeviceId so the panel's clients are indistinguishable upstream.
func TestAuthorizationHeaderCarriesSharedDevice(t *testing.T) {
	cap, srv := newUpstreamFixture(t)
	ids := identity.NewManager(newStore(t, "auth.db"))
	node := testNode(srv.URL)
	c := New(node, ids, srv.Client())

	if _, _, _, err := c.Authenticate(context.Background(), "alice", "s3cret"); err != nil {
		t.Fatalf("Authenticate: %v", err)
	}
	headers, paths := cap.snapshot()
	if len(headers) == 0 {
		t.Fatal("no request captured")
	}
	if !strings.Contains(paths[0], "AuthenticateByName") {
		t.Fatalf("first request = %q", paths[0])
	}
	want := c.Identity()
	if want.DeviceID == "" {
		t.Fatal("client identity has no device id")
	}
	auth := headers[0].Get("X-Emby-Authorization")
	if !strings.Contains(auth, "DeviceId="+want.DeviceID) {
		t.Fatalf("authorization header %q does not carry device id %q", auth, want.DeviceID)
	}
	if ua := headers[0].Get("User-Agent"); ua != want.UserAgent {
		t.Fatalf("User-Agent = %q, want %q", ua, want.UserAgent)
	}
}

func TestSetHeadersAreSentWithRequests(t *testing.T) {
	cap, srv := newUpstreamFixture(t)
	c := New(testNode(srv.URL), identity.NewManager(newStore(t, "hdr.db")), srv.Client())
	c.SetHeaders(map[string]string{"X-Custom": "yes", "Referer": "https://example.com/"})

	if _, _, _, err := c.Authenticate(context.Background(), "alice", "s3cret"); err != nil {
		t.Fatalf("Authenticate: %v", err)
	}
	headers, _ := cap.snapshot()
	if got := headers[0].Get("X-Custom"); got != "yes" {
		t.Fatalf("X-Custom = %q", got)
	}
	if got := headers[0].Get("Referer"); got != "https://example.com/" {
		t.Fatalf("Referer = %q", got)
	}
}

// Regression: net/http ignores Header["Host"], so a configured Host override
// (a reverse-proxied upstream that routes on Host) was silently dropped.
func TestSetHeadersHostOverride(t *testing.T) {
	var gotHost string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotHost = r.Host
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{}`))
	}))
	defer srv.Close()
	c := New(testNode(srv.URL), identity.NewManager(newStore(t, "host.db")), srv.Client())
	c.SetHeaders(map[string]string{"host": "media.example.test"})

	if _, _, err := c.Request(context.Background(), http.MethodGet, "/System/Info", nil, "", nil, ""); err != nil {
		t.Fatalf("Request: %v", err)
	}
	if gotHost != "media.example.test" {
		t.Fatalf("upstream saw Host = %q, want media.example.test", gotHost)
	}
}

// Regression: operator-configured extra headers must not replace the
// impersonated identity headers (otherwise a copied cookie/UA line would break
// the "all clients share one DeviceId" and client-impersonation guarantees).
func TestSetHeadersCannotOverrideIdentityHeaders(t *testing.T) {
	cap, srv := newUpstreamFixture(t)
	ids := identity.NewManager(newStore(t, "hdr2.db"))
	c := New(testNode(srv.URL), ids, srv.Client())
	c.SetHeaders(map[string]string{
		"user-agent":           "evil-agent",
		"X-Emby-Authorization": `MediaBrowser Client="evil", Device="x", DeviceId="evil", Version="1"`,
		"X-Custom":             "yes",
	})
	if _, _, _, err := c.Authenticate(context.Background(), "alice", "s3cret"); err != nil {
		t.Fatalf("Authenticate: %v", err)
	}
	headers, _ := cap.snapshot()
	want := c.Identity()
	if got := headers[0].Get("User-Agent"); got != want.UserAgent {
		t.Fatalf("User-Agent = %q, want identity %q", got, want.UserAgent)
	}
	auth := headers[0].Get("X-Emby-Authorization")
	if !strings.Contains(auth, "DeviceId="+want.DeviceID) || strings.Contains(auth, "evil") {
		t.Fatalf("authorization header = %q", auth)
	}
	if got := headers[0].Get("X-Custom"); got != "yes" {
		t.Fatalf("extra header lost: X-Custom = %q", got)
	}
}

// Regression: an upstream response larger than the cap has to surface as an
// error instead of being silently truncated into invalid JSON.
func TestRequestRejectsOversizedResponse(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write(make([]byte, maxResponseBytes+64))
	}))
	defer srv.Close()
	c := New(testNode(srv.URL), nil, srv.Client())
	if _, _, err := c.Request(context.Background(), http.MethodGet, "/x", nil, "", nil, ""); err == nil {
		t.Fatal("want an error for an oversized response")
	}
}

// Regression: the played listing is paged (a full page must not end the scan),
// entries without a timestamp or beyond the window are excluded, and statistics
// count every in-window item even when the rendered list is capped.
func TestPlaybackSummaryPagesAndFiltersWindow(t *testing.T) {
	now := parseTestTime(t, "2026-06-08 12:00:00")
	base := now.Add(-24 * time.Hour)
	mk := func(i int, date string) string {
		return `{"Id":"p` + strconvItoa(i) + `","Name":"Movie ` + strconvItoa(i) +
			`","Type":"Movie","RunTimeTicks":10000000,"UserData":{"PlayCount":1,"Played":true,"LastPlayedDate":"` + date + `"}}`
	}
	date := func(offset time.Duration) string { return base.Add(offset).Format("2006-01-02 15:04:05") }
	page0 := make([]string, 0, summaryItemLimit+2)
	for i := 0; i < summaryItemLimit; i++ {
		page0 = append(page0, mk(i, date(time.Duration(i)*time.Second)))
	}
	// No timestamp: cannot be placed in the window. Future date: outside it.
	page0 = append(page0, `{"Id":"no-ts","Name":"No Ts","Type":"Movie","UserData":{"PlayCount":9,"Played":true}}`)
	page0 = append(page0, mk(999, date(30*24*time.Hour)))
	page1 := []string{mk(500, date(-time.Hour)), mk(501, date(-2*time.Hour)), mk(502, date(-3*time.Hour))}
	var starts []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case strings.Contains(r.URL.Path, "AuthenticateByName"):
			_, _ = w.Write([]byte(authReply))
		case strings.HasSuffix(r.URL.Path, "/Resume"):
			_, _ = w.Write([]byte(`{"Items":[]}`))
		case strings.Contains(r.URL.RawQuery, "Filters=IsPlayed"):
			starts = append(starts, r.URL.Query().Get("StartIndex"))
			items := page1
			if r.URL.Query().Get("StartIndex") == "0" {
				items = page0
			}
			_, _ = w.Write([]byte(`{"Items":[` + strings.Join(items, ",") + `]}`))
		default:
			_, _ = w.Write([]byte(`{"Items":[]}`))
		}
	}))
	defer srv.Close()

	c := New(testNode(srv.URL), nil, srv.Client())
	sum := c.PlaybackSummary(context.Background(), "alice", "s3cret", 7, now)
	if sum.Error != "" {
		t.Fatalf("summary error = %q", sum.Error)
	}
	if len(starts) != 2 || starts[0] != "0" || starts[1] != strconvItoa(summaryItemLimit) {
		t.Fatalf("StartIndex sequence = %v, want [0 %d]", starts, summaryItemLimit)
	}
	wantItems := summaryItemLimit + len(page1)
	if sum.PlayedItems != wantItems {
		t.Fatalf("PlayedItems = %d, want %d", sum.PlayedItems, wantItems)
	}
	if sum.TotalPlays != wantItems {
		t.Fatalf("TotalPlays = %d, want %d", sum.TotalPlays, wantItems)
	}
	if len(sum.Items) != summaryOutputLimit {
		t.Fatalf("rendered items = %d, want cap %d", len(sum.Items), summaryOutputLimit)
	}
	for _, item := range sum.Items {
		if item.ID == "no-ts" || item.LastPlayedTS <= sum.FromTS || item.LastPlayedTS > sum.ToTS {
			t.Fatalf("out-of-window item kept: %+v", item)
		}
	}
}

// strconvItoa avoids importing strconv just for the fixture strings.
func strconvItoa(v int) string {
	if v == 0 {
		return "0"
	}
	neg := v < 0
	if neg {
		v = -v
	}
	var buf [20]byte
	i := len(buf)
	for v > 0 {
		i--
		buf[i] = byte('0' + v%10)
		v /= 10
	}
	if neg {
		i--
		buf[i] = '-'
	}
	return string(buf[i:])
}

// PlaybackSummary is what tells the operator "the server really saw a play in
// this window" — it must keep only in-window plays and report what it kept.
func TestPlaybackSummaryCollectsWindowedPlays(t *testing.T) {
	cap, srv := newUpstreamFixture(t)
	c := New(testNode(srv.URL), identity.NewManager(newStore(t, "sum.db")), srv.Client())

	now := parseTestTime(t, "2026-06-08 12:00:00")
	sum := c.PlaybackSummary(context.Background(), "alice", "s3cret", 7, now)

	if sum.Error != "" {
		t.Fatalf("summary error = %q", sum.Error)
	}
	if sum.PlayedItems == 0 {
		t.Fatalf("no plays collected: %+v", sum)
	}
	if sum.User != "alice" {
		t.Fatalf("summary account = %q", sum.User)
	}
	if sum.LastPlayedTS == 0 {
		t.Fatalf("no last-played timestamp: %+v", sum)
	}
	if sum.DeviceID == "" {
		t.Fatalf("summary does not record the device id used: %+v", sum)
	}
	if len(sum.Items) == 0 || sum.Items[0].Name == "" {
		t.Fatalf("items = %+v", sum.Items)
	}
	for _, item := range sum.Items {
		if item.LastPlayedTS < sum.FromTS {
			t.Fatalf("out-of-window item kept: %+v (from %d)", item, sum.FromTS)
		}
		if item.ID == "r1" {
			t.Fatalf("resume-only item counted as a play: %+v", item)
		}
	}
	_, paths := cap.snapshot()
	joined := strings.Join(paths, " ")
	if !strings.Contains(joined, "Fields=UserData") {
		t.Fatalf("UserData was not requested: %v", paths)
	}
	if !strings.Contains(joined, "Filters=IsPlayed") {
		t.Fatalf("played filter was not used: %v", paths)
	}
}

func TestPlaybackSummarySurvivesAuthFailure(t *testing.T) {
	cap, srv := newUpstreamFixture(t)
	cap.set(func(c *capturingServer) { c.auth = `{"error":"bad credentials"}` })
	c := New(testNode(srv.URL), identity.NewManager(newStore(t, "bad.db")), srv.Client())

	sum := c.PlaybackSummary(context.Background(), "alice", "wrong", 7, parseTestTime(t, "2026-06-08 12:00:00"))
	if sum.Error == "" {
		t.Fatalf("expected an error to be reported, got %+v", sum)
	}
	if sum.PlayedItems != 0 {
		t.Fatalf("counted plays despite auth failure: %+v", sum)
	}
}

// ItemUserData is the single question the play verification asks: "does the
// account's UserData show this play?"
func TestItemUserDataParsesPlayState(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.Contains(r.URL.RawQuery, "Fields=UserData") {
			t.Errorf("query = %q, want Fields=UserData", r.URL.RawQuery)
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"Items":[{"Id":"i1","UserData":{"PlayCount":4,"Played":true,"PlaybackPositionTicks":1200000000,"LastPlayedDate":"2026-06-07 21:10:00"}}]}`))
	}))
	defer srv.Close()

	c := New(testNode(srv.URL), identity.NewManager(newStore(t, "ud.db")), srv.Client())
	ud, err := c.ItemUserData(context.Background(), "tok", "u1", "i1")
	if err != nil {
		t.Fatalf("ItemUserData: %v", err)
	}
	if ud.PlayCount != 4 || !ud.Played || ud.PositionTicks != 1200000000 || ud.LastPlayedTS == 0 {
		t.Fatalf("user data = %+v", ud)
	}
}

func TestItemUserDataReportsMissingItem(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"Items":[],"TotalRecordCount":0}`))
	}))
	defer srv.Close()

	c := New(testNode(srv.URL), identity.NewManager(newStore(t, "ud2.db")), srv.Client())
	if _, err := c.ItemUserData(context.Background(), "tok", "u1", "gone"); err == nil {
		t.Fatal("want an error for a missing item")
	}
}
