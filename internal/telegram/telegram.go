package telegram

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"

	"embyproxy/internal/localtime"
	"embyproxy/internal/logging"
	"embyproxy/internal/storage"
	"embyproxy/internal/upstream"

	"github.com/tidwall/gjson"
)

type Service struct {
	store *storage.Store
	log   *logging.Logger
	http  *http.Client
	// summaries is the keepalive runner's upstream account summary, wired in by
	// main. It stays an interface so this package never imports keepalive.
	summaries SummaryProvider
}

// SummaryProvider reads what each node's account actually played upstream.
type SummaryProvider interface {
	AllNodeSummaries(ctx context.Context, nodes []storage.Node, days int) []upstream.NodeSummary
	AllNodeSummariesRange(ctx context.Context, nodes []storage.Node, from, to time.Time) []upstream.NodeSummary
}

// SetSummaryProvider attaches the upstream account summary used by reports.
func (s *Service) SetSummaryProvider(p SummaryProvider) { s.summaries = p }

func New(store *storage.Store, log *logging.Logger) *Service {
	return &Service{store: store, log: log, http: &http.Client{Timeout: 12 * time.Second}}
}

// defaultAPIBase is the official Bot API endpoint.
const defaultAPIBase = "https://api.telegram.org"

// apiBase resolves the Bot API root for a config: the configured override first
// (a self-hosted Bot API server or a relay), then the official endpoint.
func apiBase(cfg storage.TGConfig) string {
	base := strings.TrimSpace(cfg.APIBase)
	if base == "" {
		return defaultAPIBase
	}
	return strings.TrimRight(base, "/")
}

// Send posts text to the configured chat. Returned errors are user-facing and never contain the bot token.
func (s *Service) Send(ctx context.Context, cfg storage.TGConfig, text string) error {
	token := strings.TrimSpace(cfg.Token)
	chat := strings.TrimSpace(cfg.Chat)
	if token == "" || chat == "" {
		return errors.New("Bot Token 或 Chat ID 未配置")
	}
	if strings.TrimSpace(text) == "" {
		return errors.New("消息内容为空")
	}
	text = withServerRemark(cfg.ServerRemark, text)
	for i, chunk := range splitTelegramMessage(text, telegramMessageLimit) {
		if len(chunk) == 0 {
			continue
		}
		if err := s.sendChunk(ctx, cfg, chunk, i+1); err != nil {
			return err
		}
	}
	return nil
}

// sendResumable sends a scheduled message chunk by chunk and persists how many
// leading chunks Telegram already accepted. After a transient failure part-way
// through a long report, the next scheduler tick resumes at the first unsent
// chunk instead of delivering the prefix again.
func (s *Service) sendResumable(ctx context.Context, cfg storage.TGConfig, text, progressKey string) error {
	token := strings.TrimSpace(cfg.Token)
	chat := strings.TrimSpace(cfg.Chat)
	if token == "" || chat == "" {
		return errors.New("Bot Token 或 Chat ID 未配置")
	}
	if strings.TrimSpace(text) == "" {
		return errors.New("消息内容为空")
	}
	text = withServerRemark(cfg.ServerRemark, text)
	chunks := splitTelegramMessage(text, telegramMessageLimit)
	start := 0
	if progressKey != "" && s.store != nil {
		raw, ok, err := s.store.KV().Get(ctx, progressKey)
		if err != nil {
			return fmt.Errorf("读取发送进度失败：%w", err)
		}
		if ok {
			start = int(int64Value(raw))
		}
	}
	if start < 0 {
		start = 0
	}
	if start > len(chunks) {
		start = len(chunks)
	}
	for i := start; i < len(chunks); i++ {
		chunk := chunks[i]
		if len(chunk) == 0 {
			continue
		}
		if err := s.sendChunk(ctx, cfg, chunk, i+1); err != nil {
			return err
		}
		if progressKey != "" && s.store != nil {
			if err := s.store.KV().Put(ctx, progressKey, strconv.Itoa(i+1)); err != nil {
				return fmt.Errorf("保存发送进度失败：%w", err)
			}
		}
	}
	return nil
}

// telegramMessageLimit is Telegram's per-message text limit (4096 characters).
// A report with many nodes and media lines can exceed it, so the text is split
// at line boundaries instead of being rejected by the Bot API.
const telegramMessageLimit = 4096

// splitTelegramMessage breaks text into chunks no longer than limit UTF-16 code
// units (what the Bot API counts; an emoji costs 2), preferring the last
// newline in the second half of the window so a line is not cut mid-way.
func splitTelegramMessage(text string, limit int) []string {
	if limit <= 0 {
		limit = telegramMessageLimit
	}
	runes := []rune(text)
	if utf16Units(runes) <= limit {
		return []string{text}
	}
	out := make([]string, 0, len(runes)/limit+2)
	for len(runes) > 0 {
		if utf16Units(runes) <= limit {
			out = append(out, string(runes))
			break
		}
		units, cut, lastBreak := 0, 0, -1
		for cut < len(runes) {
			n := 1
			if runes[cut] > 0xFFFF {
				n = 2
			}
			if units+n > limit {
				break
			}
			units += n
			cut++
			if runes[cut-1] == '\n' && units >= limit/2 {
				lastBreak = cut
			}
		}
		if lastBreak > 0 {
			cut = lastBreak
		}
		if cut == 0 {
			cut = 1 // a limit smaller than one surrogate pair: still make progress
		}
		if chunk := strings.TrimRight(string(runes[:cut]), "\n"); chunk != "" {
			out = append(out, chunk)
		}
		runes = runes[cut:]
		for len(runes) > 0 && runes[0] == '\n' {
			runes = runes[1:]
		}
	}
	return out
}

// utf16Units is the Bot API's length measure for text.
func utf16Units(runes []rune) int {
	n := 0
	for _, r := range runes {
		if r > 0xFFFF {
			n += 2
		} else {
			n++
		}
	}
	return n
}

// sendChunk posts one already-split message; part is only used for the error.
func (s *Service) sendChunk(ctx context.Context, cfg storage.TGConfig, text string, part int) error {
	token := strings.TrimSpace(cfg.Token)
	chat := strings.TrimSpace(cfg.Chat)
	body, _ := json.Marshal(map[string]any{
		"chat_id":                  chat,
		"text":                     text,
		"disable_web_page_preview": true,
	})
	endpoint := apiBase(cfg) + "/bot" + token + "/sendMessage"
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(body))
	if err != nil {
		// The request URL embeds the token, so the parse error is not surfaced.
		return errors.New("Bot Token 或 API 域名格式无效")
	}
	req.Header.Set("Content-Type", "application/json")
	res, err := s.http.Do(req)
	if err != nil {
		// *url.Error quotes the request URL, which contains the token; keep only the cause.
		var urlErr *url.Error
		if errors.As(err, &urlErr) {
			err = urlErr.Err
		}
		return fmt.Errorf("连接 Telegram 失败：%v（检查服务器能否访问 %s，或在「API 域名」里填入可用的中转地址）", err, apiBase(cfg))
	}
	defer res.Body.Close()
	if res.StatusCode >= 200 && res.StatusCode < 300 {
		// Drain a bounded amount so net/http can reuse the keep-alive connection.
		// The message is already accepted; a drain error must not trigger a resend.
		_, _ = io.Copy(io.Discard, io.LimitReader(res.Body, 64<<10))
		return nil
	}
	var payload struct {
		Description string `json:"description"`
	}
	_ = json.NewDecoder(io.LimitReader(res.Body, 64<<10)).Decode(&payload)
	description := strings.TrimSpace(payload.Description)
	prefix := ""
	if part > 1 {
		prefix = fmt.Sprintf("第 %d 段：", part)
	}
	if description == "" {
		return fmt.Errorf("Telegram 返回 %d%s", res.StatusCode, prefix)
	}
	return fmt.Errorf("Telegram 返回 %d：%s%s%s", res.StatusCode, prefix, description, chatHint(res.StatusCode, description))
}

// chatHint appends the actionable half of a Telegram error, because
// "Bad Request: chat not found" tells nobody what to do next.
func chatHint(code int, description string) string {
	lower := strings.ToLower(description)
	switch {
	case strings.Contains(lower, "chat not found"):
		return "（Chat ID 不存在：私聊要先给 bot 发一条消息，群组要把 bot 拉进去并给发消息权限）"
	case strings.Contains(lower, "bot was blocked"), strings.Contains(lower, "user is deactivated"):
		return "（对方把 bot 拉黑或停用了账号）"
	case strings.Contains(lower, "bot is not a member"):
		return "（bot 还不是该群/频道成员，先把它加进去）"
	case code == http.StatusUnauthorized, strings.Contains(lower, "unauthorized"):
		return "（Bot Token 不对，去 @BotFather 重新复制完整 token）"
	case strings.Contains(lower, "not enough rights"):
		return "（bot 在群里没有发消息权限）"
	}
	return ""
}

// BotInfo is the trimmed getMe result shown in the panel.
type BotInfo struct {
	ID       int64  `json:"id"`
	Username string `json:"username"`
	Name     string `json:"name"`
}

// GetMe validates a token without sending anything, so the panel can prove the
// token itself is good before blaming the chat.
func (s *Service) GetMe(ctx context.Context, cfg storage.TGConfig) (BotInfo, error) {
	code, payload, err := s.callAPI(ctx, cfg, "getMe", nil)
	if err != nil {
		return BotInfo{}, err
	}
	if code < 200 || code > 299 {
		return BotInfo{}, apiError(code, payload)
	}
	if !gjson.GetBytes(payload, "ok").Bool() || !gjson.GetBytes(payload, "result").Exists() {
		return BotInfo{}, errors.New("Telegram getMe 返回内容无效")
	}
	result := gjson.GetBytes(payload, "result")
	return BotInfo{
		ID:       result.Get("id").Int(),
		Username: result.Get("username").String(),
		Name:     result.Get("first_name").String(),
	}, nil
}

// ChatCandidate is one chat that has recently talked to the bot.
type ChatCandidate struct {
	ID    string `json:"id"`
	Title string `json:"title"`
	Type  string `json:"type"`
}

// RecentChats reads getUpdates and lists the chats that spoke to the bot, which
// is the reliable way to learn a numeric chat id: the user sends "/start" to the
// bot, then picks the id here instead of guessing it.
func (s *Service) RecentChats(ctx context.Context, cfg storage.TGConfig) ([]ChatCandidate, error) {
	code, payload, err := s.callAPI(ctx, cfg, "getUpdates", map[string]any{"limit": 100, "timeout": 0})
	if err != nil {
		return nil, err
	}
	if code < 200 || code > 299 {
		return nil, apiError(code, payload)
	}
	seen := map[string]bool{}
	out := make([]ChatCandidate, 0, 4)
	for _, update := range gjson.GetBytes(payload, "result").Array() {
		for _, key := range []string{"message", "edited_message", "channel_post", "my_chat_member"} {
			chat := update.Get(key + ".chat")
			if !chat.Exists() {
				continue
			}
			id := chat.Get("id").String()
			if !telegramChatIDRE.MatchString(id) || seen[id] {
				continue
			}
			seen[id] = true
			title := chat.Get("title").String()
			if title == "" {
				title = strings.TrimSpace(chat.Get("first_name").String() + " " + chat.Get("last_name").String())
			}
			if title == "" {
				title = chat.Get("username").String()
			}
			if title == "" {
				title = "(未命名会话)"
			}
			out = append(out, ChatCandidate{ID: id, Title: title, Type: chat.Get("type").String()})
		}
	}
	return out, nil
}

var telegramChatIDRE = regexp.MustCompile(`^-?[0-9]+$`)

// callAPI issues one Bot API call and returns status plus body.
func (s *Service) callAPI(ctx context.Context, cfg storage.TGConfig, method string, query map[string]any) (int, []byte, error) {
	token := strings.TrimSpace(cfg.Token)
	if token == "" {
		return 0, nil, errors.New("请先填写 Bot Token")
	}
	endpoint := apiBase(cfg) + "/bot" + token + "/" + method
	var body io.Reader
	if query != nil {
		encoded, err := json.Marshal(query)
		if err != nil {
			return 0, nil, err
		}
		body = bytes.NewReader(encoded)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, body)
	if err != nil {
		return 0, nil, errors.New("Bot Token 或 API 域名格式无效")
	}
	if query != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	res, err := s.http.Do(req)
	if err != nil {
		var urlErr *url.Error
		if errors.As(err, &urlErr) {
			err = urlErr.Err
		}
		return 0, nil, fmt.Errorf("连接 Telegram 失败：%v（检查服务器能否访问 %s）", err, apiBase(cfg))
	}
	defer res.Body.Close()
	payload, err := io.ReadAll(io.LimitReader(res.Body, 256<<10))
	if err != nil {
		return res.StatusCode, nil, fmt.Errorf("读取 Telegram 响应失败：%v", err)
	}
	return res.StatusCode, payload, nil
}

// apiError turns a Bot API failure body into a readable error.
func apiError(code int, payload []byte) error {
	result := gjson.GetBytes(payload, "description")
	description := strings.TrimSpace(result.String())
	if description == "" {
		return fmt.Errorf("Telegram 返回 %d", code)
	}
	return fmt.Errorf("Telegram 返回 %d：%s%s", code, description, chatHint(code, description))
}

func withServerRemark(remark, text string) string {
	remark = strings.TrimSpace(remark)
	if remark == "" {
		return text
	}
	return "🏷️ 服务器：" + remark + "\n\n" + text
}

const reportHeaderPrefix = "📊 Emby 播放日报 · "

// reportSummaryPrefix heads every window longer than one day.
const reportSummaryPrefix = "📊 Emby 播放总结 · "

// clampReportDays keeps a requested window inside 1..3650 days.
func clampReportDays(days int) int {
	if days <= 0 {
		return 1
	}
	if days > 3650 {
		return 3650
	}
	return days
}

// BuildReport renders the daily report for the window ending at reportTime (HH:mm, local time) on now's day.
func (s *Service) BuildReport(ctx context.Context, reportTime string, now int64) (string, error) {
	return s.BuildRangeReport(ctx, reportTime, 1, now)
}

// BuildRangeReport renders the report for any window: 1 day (日报), 7 (周报),
// 30 (月报) or whatever the operator asked for. The previous window of the same
// length is compared against, so "7 天" is compared with the 7 days before it.
func (s *Service) BuildRangeReport(ctx context.Context, reportTime string, days int, now int64) (string, error) {
	// The upstream playback block is optional: an operator may want the report to
	// stay about traffic only, and summarising costs one login per node.
	include := true
	if cfg, cfgErr := s.store.GetTGConfig(ctx); cfgErr == nil {
		include = cfg.IncludeAccounts()
	}
	return s.BuildRangeReportWithAccounts(ctx, reportTime, days, now, include)
}

// BuildRangeReportWithAccounts renders a report with an explicit account-block
// switch, so the panel's preview/test can honour the unsaved form instead of
// the stored config.
func (s *Service) BuildRangeReportWithAccounts(ctx context.Context, reportTime string, days int, now int64, includeAccounts bool) (string, error) {
	days = clampReportDays(days)
	if reportTime == "" {
		reportTime = "00:00"
	}
	var hh, mm int
	_, _ = fmt.Sscanf(reportTime, "%d:%d", &hh, &mm)
	hh = clampInt(hh, 0, 23)
	mm = clampInt(mm, 0, 59)

	tNow := localtime.FromUnixMilli(now)
	tReportToday := time.Date(tNow.Year(), tNow.Month(), tNow.Day(), hh, mm, 0, 0, localtime.Location())
	if tNow.Before(tReportToday) {
		// Before today's slot, the newest completed window ends at yesterday's.
		tReportToday = tReportToday.AddDate(0, 0, -1)
	}

	endTime := tReportToday.UnixMilli()
	tReportStart := tReportToday.AddDate(0, 0, -days)
	tPreviousStart := tReportStart.AddDate(0, 0, -days)
	startTime := tReportStart.UnixMilli()
	yesterdayEndTime := startTime
	yesterdayStartTime := tPreviousStart.UnixMilli()

	todayStats, _, _, err := s.store.GetRangeStats(ctx, startTime, endTime)
	if err != nil {
		return "", err
	}
	yesterdayStats, _, _, err := s.store.GetRangeStats(ctx, yesterdayStartTime, yesterdayEndTime)
	if err != nil {
		return "", err
	}

	today := summarize(todayStats)
	yesterday := summarize(yesterdayStats)

	nodeDisplay := map[string]string{}
	if nodes, err := s.store.ListNodes(ctx, "admin"); err == nil {
		for _, node := range nodes {
			display := strings.TrimSpace(node.DisplayName)
			if display == "" {
				display = node.Name
			}
			nodeDisplay[strings.ToLower(node.Name)] = display
		}
	}
	period := reportPeriod{
		Day:          reportWindowLabel(tReportStart, tReportToday, days),
		CurrentRange: formatReportRange(tReportStart, tReportToday),
		Header:       reportHeaderFor(tReportStart, tReportToday, days),
		CompareLabel: reportCompareLabel(days),
	}
	text := buildReportText(period, today, yesterday, nodeDisplay)
	if includeAccounts {
		if block := s.mediaReportBlock(ctx, tReportStart, tReportToday); block != "" {
			text += "\n\n" + block
		}
	}
	return text, nil
}

// clampInt bounds v to [lo, hi].
func clampInt(v, lo, hi int) int {
	if v < lo {
		return lo
	}
	if v > hi {
		return hi
	}
	return v
}

// reportHeaderFor builds the first line of a report.
func reportHeaderFor(start, end time.Time, days int) string {
	if days <= 1 {
		return reportHeaderPrefix + end.Format("2006-01-02")
	}
	return reportSummaryPrefix + reportWindowLabel(start, end, days)
}

// reportWindowLabel is the compact window label used in the header: a date for
// one day, "MM-DD ~ MM-DD" otherwise (with years when the window crosses one,
// which happens for a custom 365-day window around New Year).
func reportWindowLabel(start, end time.Time, days int) string {
	if days <= 1 {
		return end.Format("2006-01-02")
	}
	startLayout, endLayout := "01-02", "01-02"
	if start.Year() != end.Year() {
		startLayout, endLayout = "2006-01-02", "2006-01-02"
	}
	return start.Format(startLayout) + " ~ " + end.Format(endLayout) + " · 近 " + strconv.Itoa(days) + " 天"
}

// reportCompareLabel names the previous window in the comparison block.
func reportCompareLabel(days int) string {
	if days <= 1 {
		return "前一日"
	}
	return "上一周期"
}

// PreviewReport renders the report for an explicit window without sending it,
// which is what the panel's "立即推送 / 预览" buttons use.
func (s *Service) PreviewReport(ctx context.Context, days int, now int64) (string, error) {
	cfg, err := s.store.GetTGConfig(ctx)
	if err != nil {
		return "", err
	}
	return s.BuildRangeReport(ctx, cfg.ReportTime, days, now)
}

// SendReport renders and sends a report for the requested window right now.
func (s *Service) SendReport(ctx context.Context, days int, now int64) (string, error) {
	cfg, err := s.store.GetTGConfig(ctx)
	if err != nil {
		return "", err
	}
	days = clampReportDays(days)
	text, err := s.BuildRangeReport(ctx, cfg.ReportTime, days, now)
	if err != nil {
		return "", err
	}
	if err := s.Send(ctx, cfg, text); err != nil {
		return text, err
	}
	return text, nil
}

// mediaReportBlock renders what each keepalive account actually played upstream:
// names, counts and when. It is the half of the report that answers "did my
// keepalive account really watch something?" instead of counting proxies.
func (s *Service) mediaReportBlock(ctx context.Context, from, to time.Time) string {
	if s.summaries == nil {
		return ""
	}
	nodes, err := s.store.ListNodes(ctx, "admin")
	if err != nil {
		return ""
	}
	candidates := make([]storage.Node, 0, len(nodes))
	display := map[string]string{}
	for _, node := range nodes {
		if strings.TrimSpace(node.KeepaliveUser) == "" || node.KeepalivePass == "" {
			continue
		}
		candidates = append(candidates, node)
		name := strings.TrimSpace(node.DisplayName)
		if name == "" {
			name = node.Name
		}
		display[strings.ToLower(node.Name)] = name
	}
	if len(candidates) == 0 {
		return ""
	}
	sums := s.summaries.AllNodeSummariesRange(ctx, candidates, from, to)
	if len(sums) == 0 {
		return ""
	}
	lines := []string{"🎬 账号播放（上游记录）"}
	for _, sum := range sums {
		name := display[strings.ToLower(sum.Node)]
		if name == "" {
			name = sum.Node
		}
		switch {
		case sum.Error != "":
			lines = append(lines, "   "+name+"：读取失败 — "+sum.Error)
		case sum.PlayedItems == 0:
			lines = append(lines, "   "+name+"：本周期上游无播放记录 ⚠️")
		default:
			lines = append(lines, fmt.Sprintf("   %s：%d 条 · 累计播放 %d 次 · 片长 %s",
				name, sum.PlayedItems, sum.TotalPlays, formatPlaybackDuration(sum.RuntimeMillis)))
			shown := 0
			for _, item := range sum.Items {
				if shown >= 3 {
					break
				}
				shown++
				detail := "      · " + formatMediaTitle(item)
				if item.LastPlayedTS > 0 {
					detail += " · " + localtime.FormatUnixMilli(item.LastPlayedTS, "01-02 15:04")
				}
				lines = append(lines, detail)
			}
			if sum.PlayedItems > shown {
				lines = append(lines, fmt.Sprintf("      · 另有 %d 条", sum.PlayedItems-shown))
			}
			if sum.LastPlayedTS > 0 {
				lines = append(lines, "      最近播放："+localtime.FormatUnixMilli(sum.LastPlayedTS, "2006-01-02 15:04"))
			}
		}
	}
	return strings.Join(lines, "\n")
}

// formatMediaTitle names one played item the way a viewer would say it.
func formatMediaTitle(item upstream.PlayedItem) string {
	title := strings.TrimSpace(item.Name)
	if item.Type != "Episode" || strings.TrimSpace(item.SeriesName) == "" {
		if title == "" {
			return "(未命名)"
		}
		return title
	}
	out := strings.TrimSpace(item.SeriesName)
	if item.SeasonNumber > 0 || item.EpisodeNumber > 0 {
		out += fmt.Sprintf(" S%02dE%02d", item.SeasonNumber, item.EpisodeNumber)
	}
	if title != "" && title != item.SeriesName {
		out += " · " + title
	}
	return out
}

func (s *Service) CheckAndSendReport(ctx context.Context) error {
	cfg, err := s.store.GetTGConfig(ctx)
	if err != nil || !cfg.Enabled || !cfg.ReportEnabled || cfg.Token == "" || cfg.Chat == "" {
		return err
	}
	now := time.Now().UnixMilli()
	day := storage.BeijingDate(now)
	hhmm := storage.BeijingHHMM(now)
	reportTime := cfg.ReportTime
	if reportTime == "" {
		reportTime = "00:00"
	}
	if hhmm < reportTime {
		return nil
	}
	kv := s.store.KV()
	cntKey := "report:cnt:" + day
	cntRaw, err := kvGetChecked(ctx, kv, cntKey)
	if err != nil {
		s.log.Warn("telegram", "report state read failed", map[string]any{"event": "reportStateReadFailed", "key": cntKey, "error": err.Error()})
		return err
	}
	cntState := strings.TrimSpace(cntRaw)
	resumeKey := cntKey + ":chunk"
	if cntState != "" && cntState != "sending" {
		return nil
	}
	days := cfg.ReportDaysOrDefault()
	// The cadence is tracked per window length, so switching 7 -> 30 days does
	// not stay suppressed by the previous window's last send day.
	lastKey := "report:lastDay:" + strconv.Itoa(days)
	lastDayRaw, err := kvGetChecked(ctx, kv, lastKey)
	if err != nil {
		s.log.Warn("telegram", "report state read failed", map[string]any{"event": "reportStateReadFailed", "key": lastKey, "error": err.Error()})
		return err
	}
	lastDay := strings.TrimSpace(lastDayRaw)
	// A 7-day report is a weekly push, a 30-day report a monthly one: without
	// this gate the scheduler would send a "近 7 天" digest every morning.
	if days > 1 && !reportDue(day, days, lastDay) {
		return nil
	}
	text, err := s.BuildRangeReport(ctx, cfg.ReportTime, days, now)
	if err != nil {
		return err
	}
	if cntState == "sending" {
		// A previous tick already claimed today's report. Resume only when at
		// least one chunk was durably recorded; a claim without progress means
		// the process died around the first send, so stay at-most-once.
		progress, readErr := kvGetChecked(ctx, kv, resumeKey)
		if readErr != nil {
			return readErr
		}
		if strings.TrimSpace(progress) == "" {
			return nil
		}
	} else {
		// Persist an at-most-once claim before touching Telegram. If the send
		// definitely fails before any chunk is accepted the claim is released.
		if err := kv.Put(ctx, cntKey, "sending"); err != nil {
			return fmt.Errorf("telegram report claim: %w", err)
		}
		if err := kv.Put(ctx, resumeKey, "0"); err != nil {
			_ = kv.Delete(ctx, cntKey)
			return fmt.Errorf("telegram report chunk state: %w", err)
		}
	}
	// Persist an at-most-once claim before touching Telegram. If the send
	// definitely fails the claim is released; a crash after Telegram accepted
	// the message leaves the claim in place instead of re-sending every minute.
	if err := s.sendResumable(ctx, cfg, text, resumeKey); err != nil {
		progress, readErr := kvGetChecked(context.WithoutCancel(ctx), kv, resumeKey)
		if readErr != nil || int64Value(progress) == 0 {
			// Nothing was confirmed delivered; allow a clean retry next tick.
			_ = kv.Delete(context.WithoutCancel(ctx), cntKey)
			_ = kv.Delete(context.WithoutCancel(ctx), resumeKey)
		}
		s.log.Warn("telegram", "report send failed", map[string]any{"event": "dailyReportSendFailed", "day": day, "error": err.Error()})
		return nil
	}
	if err := kv.Put(ctx, cntKey, "1"); err != nil {
		s.log.Error("telegram", "report dedup state write failed", map[string]any{"event": "reportStateWriteFailed", "key": cntKey, "error": err.Error()})
		return err
	}
	if err := kv.Put(ctx, lastKey, day); err != nil {
		s.log.Error("telegram", "report dedup state write failed", map[string]any{"event": "reportStateWriteFailed", "key": lastKey, "error": err.Error()})
		return err
	}
	_ = kv.Delete(ctx, resumeKey)
	s.log.Debug("telegram", "report sent", map[string]any{"event": "dailyReportSent", "day": day, "days": days})
	return nil
}

// reportDue reports whether a scheduled multi-day report is due on day. The
// stored last scheduled send day is compared in the configured time zone; a
// missing or unreadable value means "send now", so a fresh install or a manual
// KV reset does not silently postpone the report.
func reportDue(day string, days int, lastDay string) bool {
	if days <= 1 {
		return true
	}
	if strings.TrimSpace(lastDay) == "" {
		return true
	}
	loc := localtime.Location()
	today, err := time.ParseInLocation("2006-01-02", day, loc)
	if err != nil {
		return true
	}
	last, err := time.ParseInLocation("2006-01-02", strings.TrimSpace(lastDay), loc)
	if err != nil {
		return true
	}
	return !today.Before(last.AddDate(0, 0, days))
}

type reportPeriod struct {
	Day          string
	CurrentRange string
	// Header overrides the first line; empty means "日报 + Day".
	Header string
	// CompareLabel names the previous window ("前一日" / "上一周期").
	CompareLabel string
}

// header renders the first line of the report.
func (p reportPeriod) header() string {
	if strings.TrimSpace(p.Header) != "" {
		return p.Header
	}
	return reportHeaderPrefix + p.Day
}

// compareLabel renders the comparison caption.
func (p reportPeriod) compareLabel() string {
	if strings.TrimSpace(p.CompareLabel) != "" {
		return p.CompareLabel
	}
	return "前一日"
}

func buildReportText(period reportPeriod, today, yesterday summary, nodeDisplay map[string]string) string {
	if today.Plays == 0 && today.PlaybackMillis == 0 {
		return buildEmptyDayReport(period, today, yesterday)
	}
	lines := []string{
		period.header(),
		"",
		"🕒 统计周期",
		"   " + period.CurrentRange,
		"",
		fmt.Sprintf("▶ 播放 %d 次 · %d 会话 · %d 节点", today.Plays, today.Sessions, len(today.NodeMap)),
	}
	lines = append(lines, fmt.Sprintf("   播放时长 %s", formatPlaybackDuration(today.PlaybackMillis)))
	lines = append(lines, fmt.Sprintf("   入站 %s | 出站 %s", formatBytes(today.InboundBytes), formatBytes(today.OutboundBytes)))
	if today.Errors > 0 {
		lines = append(lines, fmt.Sprintf("   ⚠️ 播放出错：%d 次", today.Errors))
	}
	lines = appendComparison(lines, period.compareLabel(), today, yesterday, true)
	if entries := rankEntries(today.NodeMap, today.Plays, nodeDisplay); len(entries) > 0 {
		lines = append(lines, "", "🏆 节点排行:")
		lines = append(lines, entries...)
	}
	if entries := rankEntries(today.ClientMap, today.Plays, nil); len(entries) > 0 {
		lines = append(lines, "", "📱 客户端排行:")
		lines = append(lines, entries...)
	}
	return strings.Join(lines, "\n")
}

func buildEmptyDayReport(period reportPeriod, today, yesterday summary) string {
	lines := []string{
		period.header(),
		"",
		"🕒 统计周期",
		"   " + period.CurrentRange,
		"",
		"📭 本周期无播放",
	}
	if hasPlaybackActivity(yesterday) {
		lines = appendComparison(lines, period.compareLabel(), today, yesterday, false)
	}
	return strings.Join(lines, "\n")
}

func hasPlaybackActivity(s summary) bool {
	return s.Plays != 0 || s.PlaybackMillis != 0 || s.Sessions != 0 || s.InboundBytes != 0 || s.OutboundBytes != 0
}

func appendComparison(lines []string, label string, current, previous summary, includeErrors bool) []string {
	lines = append(lines, "")
	if current.Plays == previous.Plays &&
		current.PlaybackMillis == previous.PlaybackMillis &&
		current.Sessions == previous.Sessions &&
		current.InboundBytes == previous.InboundBytes &&
		current.OutboundBytes == previous.OutboundBytes &&
		(!includeErrors || current.Errors == previous.Errors) {
		return append(lines, "📈 较"+label+"  无变化")
	}
	comparison := fmt.Sprintf("📈 较%s  播放 %s · 会话 %s",
		label,
		formatSignedInt(current.Plays-previous.Plays),
		formatSignedInt(current.Sessions-previous.Sessions))
	if includeErrors && current.Errors != previous.Errors {
		comparison += fmt.Sprintf(" · 播放出错 %s", formatSignedInt(current.Errors-previous.Errors))
	}
	return append(lines,
		comparison,
		fmt.Sprintf("   播放时长 %s", formatSignedPlaybackDuration(current.PlaybackMillis-previous.PlaybackMillis)),
		fmt.Sprintf("   入站 %s | 出站 %s",
			formatSignedBytes(current.InboundBytes-previous.InboundBytes),
			formatSignedBytes(current.OutboundBytes-previous.OutboundBytes)))
}

func formatReportRange(start, end time.Time) string {
	return start.Format("2006-01-02 15:04") + " 至 " + end.Format("2006-01-02 15:04")
}

func (s *Service) CheckKeepaliveAndNotify(ctx context.Context) error {
	cfg, err := s.store.GetTGConfig(ctx)
	if err != nil || !cfg.Enabled || cfg.Token == "" || cfg.Chat == "" {
		return err
	}
	now := time.Now().UnixMilli()
	day := storage.BeijingDate(now)
	hhmm := storage.BeijingHHMM(now)
	nodes, err := s.store.ListNodes(ctx, "admin")
	if err != nil {
		return err
	}
	states, err := s.store.GetAllKeepaliveStates(ctx)
	if err != nil {
		return err
	}
	stateMap := map[string]storage.KeepaliveState{}
	for _, state := range states {
		stateMap[state.Node] = state
	}
	for _, node := range nodes {
		if node.RenewDays <= 0 {
			continue
		}
		state := stateMap["admin:"+node.Name]
		lastPlayTS := state.LastPlayTS
		if lastPlayTS == 0 {
			lastPlayTS = state.AnchorTS
		}
		dueTS := lastPlayTS + int64(node.RenewDays)*86400000
		remindFromTS := dueTS - int64(node.RemindBeforeDays)*86400000
		if now < remindFromTS {
			continue
		}
		keepaliveAt := node.KeepaliveAt
		if keepaliveAt == "" {
			keepaliveAt = "00:00"
		}
		if hhmm < keepaliveAt {
			continue
		}
		maxPerDay := node.KeepaliveMaxPerDay
		if maxPerDay <= 0 {
			maxPerDay = 1
		}
		notifyCount := 0
		if state.NotifyCountDay == day {
			notifyCount = state.NotifyCount
		}
		if notifyCount >= maxPerDay {
			continue
		}
		kv := s.store.KV()
		lastNotifyKey := "keepalive:last:admin:" + node.Name + ":" + day
		lastNotifyRaw, err := kvGetChecked(ctx, kv, lastNotifyKey)
		if err != nil {
			s.log.Warn("telegram", "keepalive notify state read failed", map[string]any{"event": "keepaliveStateReadFailed", "node": node.Name, "key": lastNotifyKey, "error": err.Error()})
			continue
		}
		lastNotifyTS := int64Value(lastNotifyRaw)
		if lastNotifyTS > 0 && now-lastNotifyTS < 60*60000 {
			continue
		}
		daysLeft := int((dueTS - now + 86400000 - 1) / 86400000)
		if daysLeft < 0 {
			daysLeft = 0
		}
		lastPlay := "从未"
		if lastPlayTS > 0 {
			lastPlay = localtime.FormatUnixMilli(lastPlayTS, "2006-01-02 15:04")
		}
		display := node.DisplayName
		if display == "" {
			display = node.Name
		}
		lines := []string{
			"保号提醒：" + display,
			"节点：" + node.Name,
			fmt.Sprintf("保号周期：%d 天", node.RenewDays),
			fmt.Sprintf("到期还剩：%d 天", daysLeft),
			"上次播放：" + lastPlay,
		}
		if node.Note != "" {
			lines = append(lines, "备注："+node.Note)
		}
		digestKey := "keepalive:digest:admin:" + node.Name + ":" + day
		digest := storage.FNV1a(strings.Join([]string{node.Name, strconv.Itoa(node.RenewDays), strconv.Itoa(node.RemindBeforeDays), strconv.FormatInt(dueTS, 10), strconv.FormatInt(lastPlayTS, 10)}, "|"))
		prevDigest, err := kvGetChecked(ctx, kv, digestKey)
		if err != nil {
			s.log.Warn("telegram", "keepalive digest read failed", map[string]any{"event": "keepaliveStateReadFailed", "node": node.Name, "key": digestKey, "error": err.Error()})
			continue
		}
		if node.KeepaliveChangeOnly && prevDigest == digest {
			continue
		}
		// Claim before sending so a write failure after delivery cannot cause a
		// duplicate notification on the next scheduler tick.
		if err := kv.Put(ctx, lastNotifyKey, strconv.FormatInt(now, 10)); err != nil {
			s.log.Warn("telegram", "keepalive notify claim failed", map[string]any{"event": "keepaliveStateWriteFailed", "node": node.Name, "key": lastNotifyKey, "error": err.Error()})
			continue
		}
		if err := s.Send(ctx, cfg, strings.Join(lines, "\n")); err != nil {
			_ = kv.Delete(ctx, lastNotifyKey)
			s.log.Warn("telegram", "keepalive send failed", map[string]any{"event": "keepaliveSendFailed", "node": node.Name, "day": day, "error": err.Error()})
			continue
		}
		if err := kv.Put(ctx, digestKey, digest); err != nil {
			s.log.Warn("telegram", "keepalive digest write failed", map[string]any{"event": "keepaliveStateWriteFailed", "node": node.Name, "key": digestKey, "error": err.Error()})
		}
		if err := s.store.UpdateKeepaliveNotify(ctx, "admin", node.Name, day, notifyCount+1, day); err != nil {
			s.log.Warn("telegram", "keepalive notify count write failed", map[string]any{"event": "keepaliveStateWriteFailed", "node": node.Name, "error": err.Error()})
		}
		s.log.Debug("telegram", "keepalive sent", map[string]any{"event": "keepaliveSent", "node": node.Name, "day": day, "count": notifyCount + 1})
	}
	return nil
}

type summary struct {
	Plays          int64
	PlaybackMillis int64
	InboundBytes   int64
	OutboundBytes  int64
	Sessions       int64
	Errors         int64
	NodeMap        map[string]int64
	ClientMap      map[string]int64
}

func summarize(rows []storage.PlayStat) summary {
	out := summary{NodeMap: map[string]int64{}, ClientMap: map[string]int64{}}
	for _, row := range rows {
		out.Plays += row.Plays
		out.PlaybackMillis += row.PlaybackMillis
		out.InboundBytes += row.InboundBytes
		out.OutboundBytes += row.OutboundBytes
		out.Sessions += row.Sessions
		out.Errors += row.Errors
		out.NodeMap[row.Node] += row.Plays
		out.ClientMap[row.Client] += row.Plays
	}
	return out
}

func rankEntries(values map[string]int64, total int64, display map[string]string) []string {
	if len(values) == 0 {
		return nil
	}
	type pair struct {
		Key   string
		Value int64
	}
	pairs := make([]pair, 0, len(values))
	for key, value := range values {
		if value <= 0 {
			continue
		}
		pairs = append(pairs, pair{Key: key, Value: value})
	}
	if len(pairs) == 0 {
		return nil
	}
	sort.Slice(pairs, func(i, j int) bool { return pairs[i].Value > pairs[j].Value })
	if len(pairs) > 99 {
		pairs = pairs[:99]
	}
	lines := make([]string, len(pairs))
	for i, p := range pairs {
		name := p.Key
		if display != nil && display[strings.ToLower(p.Key)] != "" {
			name = display[strings.ToLower(p.Key)]
		}
		lines[i] = fmt.Sprintf("   %d. %s — %d 次 (%s)", i+1, name, p.Value, formatPercent(p.Value, total))
	}
	return lines
}

func formatBytes(value int64) string {
	if value <= 0 {
		return "0B"
	}
	units := []struct {
		name   string
		size   float64
		digits int
	}{
		{name: "PB", size: 1e15, digits: 2},
		{name: "TB", size: 1e12, digits: 2},
		{name: "GB", size: 1e9, digits: 2},
		{name: "MB", size: 1e6, digits: 1},
	}
	for _, unit := range units {
		if float64(value) >= unit.size {
			return fmt.Sprintf("%.*f %s", unit.digits, float64(value)/unit.size, unit.name)
		}
	}
	if value >= 1e3 {
		return fmt.Sprintf("%.1f KB", float64(value)/1e3)
	}
	return fmt.Sprintf("%dB", value)
}

func formatSignedBytes(value int64) string {
	if value == 0 {
		return "0B"
	}
	prefix := "+"
	if value < 0 {
		prefix = "-"
		value = -value
	}
	return prefix + formatBytes(value)
}

func formatPlaybackDuration(milliseconds int64) string {
	if milliseconds <= 0 {
		return "0 秒"
	}
	totalSeconds := milliseconds / int64(time.Second/time.Millisecond)
	days := totalSeconds / 86400
	hours := totalSeconds % 86400 / 3600
	minutes := totalSeconds % 3600 / 60
	seconds := totalSeconds % 60
	if days > 0 {
		return fmt.Sprintf("%d 天 %d 小时", days, hours)
	}
	if hours > 0 {
		return fmt.Sprintf("%d 小时 %d 分", hours, minutes)
	}
	if minutes > 0 {
		return fmt.Sprintf("%d 分 %d 秒", minutes, seconds)
	}
	return fmt.Sprintf("%d 秒", seconds)
}

func formatSignedPlaybackDuration(milliseconds int64) string {
	if milliseconds == 0 {
		return "0 秒"
	}
	prefix := "+"
	if milliseconds < 0 {
		prefix = "-"
		milliseconds = -milliseconds
	}
	return prefix + formatPlaybackDuration(milliseconds)
}

func formatSignedInt(value int64) string {
	if value > 0 {
		return "+" + strconv.FormatInt(value, 10)
	}
	return strconv.FormatInt(value, 10)
}

func formatPercent(part, total int64) string {
	if total <= 0 {
		if part > 0 {
			return "100.0%"
		}
		return "0.0%"
	}
	return fmt.Sprintf("%.1f%%", float64(part)*100/float64(total))
}

func mustKVGet(ctx context.Context, kv *storage.KV, key string) string {
	value, ok, err := kv.Get(ctx, key)
	if err != nil || !ok {
		return ""
	}
	return value
}

func kvGetChecked(ctx context.Context, kv *storage.KV, key string) (string, error) {
	value, ok, err := kv.Get(ctx, key)
	if err != nil {
		return "", err
	}
	if !ok {
		return "", nil
	}
	return value, nil
}

func int64Value(value string) int64 {
	n, _ := strconv.ParseInt(strings.TrimSpace(value), 10, 64)
	return n
}
