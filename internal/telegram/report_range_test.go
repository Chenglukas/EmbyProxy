package telegram

import (
	"context"
	"strings"
	"testing"
	"time"

	"embyproxy/internal/localtime"
	"embyproxy/internal/storage"
	"embyproxy/internal/upstream"
)

// stubSummaries stands in for the keepalive runner: it records what window was
// asked for and answers with a canned summary per node.
type stubSummaries struct {
	sums     []upstream.NodeSummary
	gotDays  int
	gotNodes int
	gotFrom  time.Time
	gotTo    time.Time
}

func (s *stubSummaries) AllNodeSummaries(_ context.Context, nodes []storage.Node, days int) []upstream.NodeSummary {
	s.gotDays = days
	s.gotNodes = len(nodes)
	return s.sums
}

func (s *stubSummaries) AllNodeSummariesRange(_ context.Context, nodes []storage.Node, from, to time.Time) []upstream.NodeSummary {
	s.gotFrom = from
	s.gotTo = to
	s.gotDays = int(to.Sub(from).Hours()/24 + 0.5)
	s.gotNodes = len(nodes)
	return s.sums
}

func seedKeepaliveNode(t *testing.T, store *storage.Store, name, display string) {
	t.Helper()
	node := storage.Node{
		Name:          name,
		Target:        "http://127.0.0.1:8096",
		DisplayName:   display,
		KeepaliveUser: "alice",
		KeepalivePass: "s3cret",
	}
	if err := store.SaveNode(context.Background(), "admin", node); err != nil {
		t.Fatalf("SaveNode: %v", err)
	}
}

func reportNow(t *testing.T, value string) int64 {
	t.Helper()
	parsed, err := time.ParseInLocation("2006-01-02 15:04:05", value, localtime.Location())
	if err != nil {
		t.Fatalf("parse %q: %v", value, err)
	}
	return parsed.UnixMilli()
}

// A weekly report has to say it is weekly, name the window, compare against the
// previous window, and carry the upstream playback block.
func TestBuildRangeReportWeeklyIncludesMediaBlock(t *testing.T) {
	store := newTelegramTestStore(t)
	seedKeepaliveNode(t, store, "alpha", "朋友服")
	svc := New(store, nil)
	stub := &stubSummaries{sums: []upstream.NodeSummary{{
		Node:          "alpha",
		PlayedItems:   4,
		TotalPlays:    6,
		RuntimeMillis: 3 * 3600 * 1000,
		LastPlayedTS:  reportNow(t, "2026-06-07 21:10:00"),
		Items: []upstream.PlayedItem{
			{ID: "m1", Name: "流浪地球", Type: "Movie", LastPlayedTS: reportNow(t, "2026-06-07 21:10:00")},
			{ID: "e1", Name: "第一集", Type: "Episode", SeriesName: "漫长的季节", SeasonNumber: 1, EpisodeNumber: 1, LastPlayedTS: reportNow(t, "2026-06-06 20:00:00")},
			{ID: "e2", Name: "第二集", Type: "Episode", SeriesName: "漫长的季节", SeasonNumber: 1, EpisodeNumber: 2, LastPlayedTS: reportNow(t, "2026-06-06 21:00:00")},
			{ID: "m2", Name: "沙丘", Type: "Movie", LastPlayedTS: reportNow(t, "2026-06-05 22:00:00")},
		},
	}}}
	svc.SetSummaryProvider(stub)

	text, err := svc.BuildRangeReport(context.Background(), "08:00", 7, reportNow(t, "2026-06-08 12:00:00"))
	if err != nil {
		t.Fatalf("BuildRangeReport: %v", err)
	}
	wants := []string{
		"📊 Emby 播放总结 · 06-01 ~ 06-08 · 近 7 天",
		"2026-06-01 08:00 至 2026-06-08 08:00",
		"🎬 账号播放（上游记录）",
		"朋友服：4 条 · 累计播放 6 次 · 片长 3 小时",
		"· 流浪地球",
		"· 漫长的季节 S01E01 · 第一集",
		"· 另有 1 条",
		"最近播放：2026-06-07 21:10",
	}
	for _, want := range wants {
		if !strings.Contains(text, want) {
			t.Fatalf("report is missing %q\n---\n%s", want, text)
		}
	}
	if strings.Contains(text, "前一日") {
		t.Fatalf("weekly report still says 前一日:\n%s", text)
	}
	if stub.gotDays != 7 {
		t.Fatalf("summary window = %d days, want 7", stub.gotDays)
	}
	if stub.gotNodes != 1 {
		t.Fatalf("summary asked about %d nodes, want 1", stub.gotNodes)
	}
}

// A one-day report keeps the old wording so existing chats do not change shape,
// and a node with no upstream plays is called out instead of being left blank.
func TestBuildRangeReportDailyFlagsMissingPlays(t *testing.T) {
	store := newTelegramTestStore(t)
	seedKeepaliveNode(t, store, "alpha", "")
	svc := New(store, nil)
	svc.SetSummaryProvider(&stubSummaries{sums: []upstream.NodeSummary{{Node: "alpha"}}})

	text, err := svc.BuildRangeReport(context.Background(), "08:00", 1, reportNow(t, "2026-06-08 12:00:00"))
	if err != nil {
		t.Fatalf("BuildRangeReport: %v", err)
	}
	if !strings.Contains(text, "📊 Emby 播放日报 · 2026-06-08") {
		t.Fatalf("daily header missing:\n%s", text)
	}
	if !strings.Contains(text, "alpha：本周期上游无播放记录 ⚠️") {
		t.Fatalf("missing-plays warning not rendered:\n%s", text)
	}
}

// The comparison wording is what tells the reader which window "上一周期" means;
// it has to follow the selected length, not the day only.
func TestReportLabelsFollowWindow(t *testing.T) {
	if got := reportCompareLabel(1); got != "前一日" {
		t.Fatalf("reportCompareLabel(1) = %q", got)
	}
	for _, days := range []int{7, 30, 90} {
		if got := reportCompareLabel(days); got != "上一周期" {
			t.Fatalf("reportCompareLabel(%d) = %q", days, got)
		}
	}
	tStart := time.UnixMilli(reportNow(t, "2026-06-01 08:00:00"))
	tEnd := time.UnixMilli(reportNow(t, "2026-06-08 08:00:00"))
	if got := reportWindowLabel(tStart, tEnd, 7); got != "06-01 ~ 06-08 · 近 7 天" {
		t.Fatalf("reportWindowLabel = %q", got)
	}
	if got := reportWindowLabel(tStart, tEnd, 1); got != "2026-06-08" {
		t.Fatalf("daily label = %q", got)
	}
	if got := reportHeaderFor(tStart, tEnd, 1); got != reportHeaderPrefix+"2026-06-08" {
		t.Fatalf("daily header = %q", got)
	}
	if got := reportHeaderFor(tStart, tEnd, 30); !strings.Contains(got, "近 30 天") {
		t.Fatalf("month header = %q", got)
	}
}

func TestBuildRangeReportReportsSummaryErrors(t *testing.T) {
	store := newTelegramTestStore(t)
	seedKeepaliveNode(t, store, "alpha", "备用")
	svc := New(store, nil)
	svc.SetSummaryProvider(&stubSummaries{sums: []upstream.NodeSummary{{Node: "alpha", Error: "登录失败"}}})

	text, err := svc.BuildRangeReport(context.Background(), "08:00", 30, reportNow(t, "2026-06-08 12:00:00"))
	if err != nil {
		t.Fatalf("BuildRangeReport: %v", err)
	}
	if !strings.Contains(text, "备用：读取失败 — 登录失败") {
		t.Fatalf("summary error not rendered:\n%s", text)
	}
	if !strings.Contains(text, "近 30 天") {
		t.Fatalf("month window not named:\n%s", text)
	}
}

// The window has to be clamped: a stray 0 must not produce an empty report and a
// 4000 must not ask the upstream for eleven years of history.
func TestBuildRangeReportClampsDays(t *testing.T) {
	store := newTelegramTestStore(t)
	seedKeepaliveNode(t, store, "alpha", "")
	svc := New(store, nil)
	stub := &stubSummaries{}
	svc.SetSummaryProvider(stub)

	if _, err := svc.BuildRangeReport(context.Background(), "08:00", 0, reportNow(t, "2026-06-08 12:00:00")); err != nil {
		t.Fatalf("BuildRangeReport: %v", err)
	}
	if stub.gotDays != 1 {
		t.Fatalf("0 days clamped to %d, want 1", stub.gotDays)
	}
	if _, err := svc.BuildRangeReport(context.Background(), "08:00", 100000, reportNow(t, "2026-06-08 12:00:00")); err != nil {
		t.Fatalf("BuildRangeReport: %v", err)
	}
	if stub.gotDays > 3650 {
		t.Fatalf("days not clamped: %d", stub.gotDays)
	}
}

// Nodes without keepalive credentials cannot be summarised, so they must not be
// sent to the provider (and the block disappears entirely when none are left).
func TestMediaReportBlockSkipsNodesWithoutCredentials(t *testing.T) {
	store := newTelegramTestStore(t)
	if err := store.SaveNode(context.Background(), "admin", storage.Node{Name: "plain", Target: "http://127.0.0.1:8096"}); err != nil {
		t.Fatalf("SaveNode: %v", err)
	}
	svc := New(store, nil)
	stub := &stubSummaries{}
	svc.SetSummaryProvider(stub)

	from := time.Date(2026, 6, 1, 8, 0, 0, 0, localtime.Location())
	to := from.AddDate(0, 0, 7)
	if block := svc.mediaReportBlock(context.Background(), from, to); block != "" {
		t.Fatalf("block = %q, want empty", block)
	}
	if stub.gotNodes != 0 {
		t.Fatalf("provider asked about %d nodes, want 0", stub.gotNodes)
	}
}

// Turning the account block off keeps the report about traffic only — and must
// not cost a login per node.
func TestBuildRangeReportRespectsAccountToggle(t *testing.T) {
	store := newTelegramTestStore(t)
	seedKeepaliveNode(t, store, "alpha", "朋友服")
	if err := store.SaveTGConfig(context.Background(), storage.TGConfig{
		Enabled: true, Token: "1:abc", Chat: "42", ReportEnabled: true, ReportTime: "08:00",
		ReportDays: 7, ReportAccounts: storage.TriFalse,
	}); err != nil {
		t.Fatalf("SaveTGConfig: %v", err)
	}
	svc := New(store, nil)
	stub := &stubSummaries{sums: []upstream.NodeSummary{{Node: "alpha", PlayedItems: 1, TotalPlays: 1}}}
	svc.SetSummaryProvider(stub)

	text, err := svc.BuildRangeReport(context.Background(), "08:00", 7, reportNow(t, "2026-06-08 12:00:00"))
	if err != nil {
		t.Fatalf("BuildRangeReport: %v", err)
	}
	if strings.Contains(text, "🎬 账号播放") {
		t.Fatalf("account block rendered while disabled:\n%s", text)
	}
	if stub.gotNodes != 0 {
		t.Fatalf("summary provider called with %d nodes while disabled", stub.gotNodes)
	}
	if !strings.Contains(text, "近 7 天") {
		t.Fatalf("report lost its window:\n%s", text)
	}
}

// Regression: the Bot API rejects messages over 4096 UTF-16 units, so long
// reports are split at line boundaries; an emoji counts as two units and must
// never be cut in half.
func TestSplitTelegramMessage(t *testing.T) {
	if got := splitTelegramMessage("短消息", 4096); len(got) != 1 || got[0] != "短消息" {
		t.Fatalf("short text changed: %#v", got)
	}
	if got := splitTelegramMessage("abc\ndef", 10); len(got) != 1 || got[0] != "abc\ndef" {
		t.Fatalf("fitting text split: %#v", got)
	}

	// Line-oriented text splits on newlines, never mid-line.
	lines := []string{"line one", "line two", "line three", "line four", "line five"}
	text := strings.Join(lines, "\n")
	chunks := splitTelegramMessage(text, 20)
	if len(chunks) < 2 {
		t.Fatalf("long text not split: %#v", chunks)
	}
	for _, chunk := range chunks {
		if utf16Units([]rune(chunk)) > 20 {
			t.Fatalf("chunk too long: %q", chunk)
		}
		if strings.Contains(chunk, "line on") && !strings.Contains(chunk, "line one") {
			t.Fatalf("line cut mid-way: %q", chunk)
		}
	}
	if strings.Join(chunks, "\n") != text {
		t.Fatalf("newline split changed the content:\n%q\nvs\n%q", strings.Join(chunks, "\n"), text)
	}

	// A single line over the limit is cut by length, and no text is lost.
	long := strings.Repeat("中文", 15) // 30 units
	chunks = splitTelegramMessage(long, 8)
	if strings.Join(chunks, "") != long {
		t.Fatalf("hard split lost text: %#v", chunks)
	}
	for _, chunk := range chunks {
		if utf16Units([]rune(chunk)) > 8 {
			t.Fatalf("hard-split chunk too long: %q", chunk)
		}
	}

	// Surrogate pairs count as 2 units and must not be cut in half.
	emoji := strings.Repeat("😀", 5)
	chunks = splitTelegramMessage(emoji, 4)
	if strings.Join(chunks, "") != emoji {
		t.Fatalf("emoji split lost text: %#v", chunks)
	}
	if len(chunks) != 3 {
		t.Fatalf("emoji split into %d chunks, want 3: %#v", len(chunks), chunks)
	}
	for _, chunk := range chunks {
		if utf16Units([]rune(chunk)) > 4 {
			t.Fatalf("emoji chunk too long: %q", chunk)
		}
	}
}

func TestFormatMediaTitle(t *testing.T) {
	cases := []struct {
		item upstream.PlayedItem
		want string
	}{
		{upstream.PlayedItem{Name: "流浪地球", Type: "Movie"}, "流浪地球"},
		{upstream.PlayedItem{Name: "第一集", Type: "Episode", SeriesName: "漫长的季节", SeasonNumber: 1, EpisodeNumber: 3}, "漫长的季节 S01E03 · 第一集"},
		{upstream.PlayedItem{Name: "漫长的季节", Type: "Episode", SeriesName: "漫长的季节"}, "漫长的季节"},
		{upstream.PlayedItem{}, "(未命名)"},
	}
	for _, tc := range cases {
		if got := formatMediaTitle(tc.item); got != tc.want {
			t.Fatalf("formatMediaTitle(%+v) = %q, want %q", tc.item, got, tc.want)
		}
	}
}

// The upstream account block must cover the same window as the proxy traffic
// numbers: the traffic window ends at the report slot (or yesterday's slot
// before it), not at "now". A midday preview of a 08:00 daily report is the case
// that used to drift by hours.
func TestMediaBlockWindowMatchesReportWindow(t *testing.T) {
	store := newTelegramTestStore(t)
	seedKeepaliveNode(t, store, "alpha", "朋友服")
	svc := New(store, nil)
	stub := &stubSummaries{sums: []upstream.NodeSummary{{Node: "alpha", PlayedItems: 1, TotalPlays: 1}}}
	svc.SetSummaryProvider(stub)

	// Midday preview: the 08:00 daily report's window closes at today 08:00.
	if _, err := svc.BuildRangeReport(context.Background(), "08:00", 1, reportNow(t, "2026-06-08 12:00:00")); err != nil {
		t.Fatalf("BuildRangeReport: %v", err)
	}
	wantTo := time.Date(2026, 6, 8, 8, 0, 0, 0, localtime.Location())
	wantFrom := wantTo.AddDate(0, 0, -1)
	if !stub.gotTo.Equal(wantTo) || !stub.gotFrom.Equal(wantFrom) {
		t.Fatalf("media window = [%s, %s], want [%s, %s]", stub.gotFrom, stub.gotTo, wantFrom, wantTo)
	}

	// Before the slot, the newest completed window ends at yesterday's slot.
	if _, err := svc.BuildRangeReport(context.Background(), "08:00", 7, reportNow(t, "2026-06-08 06:00:00")); err != nil {
		t.Fatalf("BuildRangeReport: %v", err)
	}
	wantTo = time.Date(2026, 6, 7, 8, 0, 0, 0, localtime.Location())
	wantFrom = wantTo.AddDate(0, 0, -7)
	if !stub.gotTo.Equal(wantTo) || !stub.gotFrom.Equal(wantFrom) {
		t.Fatalf("media window = [%s, %s], want [%s, %s]", stub.gotFrom, stub.gotTo, wantFrom, wantTo)
	}
}

// A multi-day report must not be pushed every morning: a 7-day report is a
// weekly push, a 30-day report monthly, and the cadence is counted per window.
func TestReportDueCadence(t *testing.T) {
	cases := []struct {
		name    string
		day     string
		days    int
		lastDay string
		want    bool
	}{
		{"daily always due", "2026-06-09", 1, "2026-06-08", true},
		{"no previous send", "2026-06-09", 7, "", true},
		{"same day already sent", "2026-06-09", 7, "2026-06-09", false},
		{"weekly waits for day 7", "2026-06-09", 7, "2026-06-03", false},
		{"weekly due on day 7", "2026-06-09", 7, "2026-06-02", true},
		{"weekly overdue still due", "2026-06-10", 7, "2026-06-02", true},
		{"monthly waits", "2026-06-09", 30, "2026-05-20", false},
		{"monthly due", "2026-06-09", 30, "2026-05-10", true},
		{"future last day does not send", "2026-06-09", 7, "2026-06-20", false},
		{"corrupt last day sends now", "2026-06-09", 7, "not-a-date", true},
		{"corrupt day sends now", "bad", 7, "2026-06-02", true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := reportDue(tc.day, tc.days, tc.lastDay); got != tc.want {
				t.Fatalf("reportDue(%q, %d, %q) = %v, want %v", tc.day, tc.days, tc.lastDay, got, tc.want)
			}
		})
	}
}
