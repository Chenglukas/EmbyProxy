package keepalive

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"embyproxy/internal/localtime"
	"embyproxy/internal/storage"
	"embyproxy/internal/upstream"

	"github.com/tidwall/gjson"
)

// bodyExcerptLen is how much of an unexpected response body is kept in errors.
const bodyExcerptLen = 200

// execute dispatches one rule and returns (status, detail, errorText).
func (r *Runner) execute(ctx context.Context, node storage.Node, rule storage.KeepaliveRule) (string, string, string) {
	switch strings.ToLower(strings.TrimSpace(rule.Kind)) {
	case storage.KeepaliveKindLogin:
		return r.doLogin(ctx, node, rule)
	case storage.KeepaliveKindPlay:
		return r.doPlay(ctx, node, rule)
	case storage.KeepaliveKindCheckin:
		return r.doCheckin(ctx, rule)
	case "":
		return StatusSkipped, "规则类型为空，已跳过", ""
	default:
		return StatusFailed, "", "未知规则类型: " + rule.Kind
	}
}

// nodeTarget returns the first target of the node without a trailing slash.
func nodeTarget(node storage.Node) string {
	return upstream.New(node, nil, nil).Target()
}

// clientFor builds the upstream client for a node, carrying the rule's own
// headers so a site that demands a Referer or a cookie can be satisfied.
func (r *Runner) clientFor(node storage.Node, rule storage.KeepaliveRule) *upstream.Client {
	c := upstream.New(node, r.ids, r.client)
	if headers := parseHeaderLines(ExpandTemplate(rule.Headers, r.now())); len(headers) > 0 {
		c.SetHeaders(headers)
	}
	return c
}

// identityNote describes the upstream-visible identity in one short clause.
func identityNote(c *upstream.Client) string {
	snap := c.Identity()
	if snap.DeviceID == "" {
		return ""
	}
	label := strings.TrimSpace(snap.Label)
	if label == "" {
		label = snap.ClientName
	}
	return "· 伪装 " + label + " · 设备 " + shortID(snap.DeviceID)
}

// shortID keeps the first 8 characters of a device ID: enough to tell devices
// apart in a report without printing a full identifier.
func shortID(id string) string {
	if len(id) <= 8 {
		return id
	}
	return id[:8]
}

// doLogin authenticates once and reports success.
func (r *Runner) doLogin(ctx context.Context, node storage.Node, rule storage.KeepaliveRule) (string, string, string) {
	if nodeTarget(node) == "" {
		return StatusSkipped, "节点未配置 target，已跳过", ""
	}
	if strings.TrimSpace(node.KeepaliveUser) == "" || node.KeepalivePass == "" {
		return StatusFailed, "", "节点未配置保号账号或密码"
	}
	c := r.clientFor(node, rule)
	sess, errText := r.authenticateWith(ctx, c, node)
	if errText != "" {
		return StatusFailed, "", errText
	}
	defer c.LogoutSession(ctx, sess.Token)
	detail := "登录成功"
	if sess.UserID != "" {
		detail = "登录成功（用户 " + sess.UserID + "）"
	}
	if sess.UserName != "" {
		detail = "登录成功（" + sess.UserName + "）"
	}
	if note := identityNote(c); note != "" {
		detail += " " + note
	}
	return StatusOK, detail, ""
}

// embySession is what a successful login yields. UserID matters because the item
// listing endpoints are user scoped on most servers: /Items without a user is
// rejected with 400 on a stock Emby, which used to make every play rule fail.
type embySession struct {
	Token    string
	UserID   string
	UserName string
}

// authenticate logs the node's keepalive account in with the legacy identity.
func (r *Runner) authenticate(ctx context.Context, node storage.Node) (embySession, string) {
	return r.authenticateWith(ctx, r.clientFor(node, storage.KeepaliveRule{}), node)
}

// authenticateWith logs in through an already configured client.
func (r *Runner) authenticateWith(ctx context.Context, c *upstream.Client, node storage.Node) (embySession, string) {
	if c.Target() == "" {
		return embySession{}, "节点未配置 target"
	}
	sess, code, payload, err := c.Authenticate(ctx, node.KeepaliveUser, node.KeepalivePass)
	if err != nil {
		return embySession{}, "登录请求失败: " + err.Error()
	}
	if code < 200 || code > 299 {
		return embySession{}, fmt.Sprintf("登录返回 HTTP %d: %s", code, loginHint(code, payload))
	}
	return embySession{Token: sess.Token, UserID: sess.UserID, UserName: sess.UserName}, ""
}

// loginHint turns the two login failures people actually hit into a sentence
// they can act on instead of a bare status code.
func loginHint(code int, payload []byte) string {
	body := strings.TrimSpace(string(payload))
	lower := strings.ToLower(body)
	switch {
	case code == http.StatusUnauthorized || code == http.StatusForbidden,
		strings.Contains(lower, "invalid username or password"):
		return excerpt(payload) + "（账号或密码不正确）"
	case code == http.StatusNotFound:
		return excerpt(payload) + "（上游地址可能不是 Emby 根路径，请检查是否有 /emby 之类的子路径）"
	case code >= 500:
		return excerpt(payload) + "（上游服务器内部错误，稍后重试或联系服主）"
	}
	return excerpt(payload)
}

// doPlay runs a full playback session: identify an item, report Playing, post
// Progress every 10 seconds of playback, then Stopped. When the rule asks for
// verification (the default) it then reads the item's UserData again: a
// play-time based keepalive only counts if the upstream recorded the play.
func (r *Runner) doPlay(ctx context.Context, node storage.Node, rule storage.KeepaliveRule) (string, string, string) {
	c := r.clientFor(node, rule)
	if c.Target() == "" {
		return StatusSkipped, "节点未配置 target，已跳过", ""
	}
	sess, errText := r.authenticateWith(ctx, c, node)
	if errText != "" {
		return StatusFailed, "", errText
	}
	token := sess.Token
	defer c.LogoutSession(ctx, token)

	itemID := strings.TrimSpace(rule.ItemID)
	var runTimeTicks int64
	if itemID == "" {
		id, ticks, e := pickItem(ctx, c, sess)
		if e != "" {
			return StatusFailed, "", e
		}
		itemID, runTimeTicks = id, ticks
	}

	var before upstream.UserData
	beforeErr := error(nil)
	verify := rule.VerifyPlayback()
	if verify {
		// A failed read is not fatal: the playback still happens, it just cannot
		// be proven afterwards, and the detail says so. The error must be kept:
		// treating a failed read as a zero baseline would turn any historical
		// PlayCount into a false "recorded" verdict.
		before, beforeErr = c.ItemUserData(ctx, token, sess.UserID, itemID)
	}

	seconds := playSeconds(rule)
	sessionPath := "/Sessions"
	query := url.Values{}
	query.Set("api_key", token)
	// Upstreams (and forks built on stock Emby) key their in-flight playback
	// state by PlaySessionId; omitting it makes POST /Sessions/Playing fail
	// with HTTP 400 "Value cannot be null. (Parameter 'key')". Use one ID for
	// the whole Playing / Progress / Stopped sequence.
	playSessionID := newPlaySessionID()

	code, payload, err := c.Request(ctx, http.MethodPost, sessionPath+"/Playing", query, token, mustJSON(playBody(itemID, playSessionID, 0)), "application/json")
	if err != nil {
		return StatusFailed, "", "开始播放失败: " + err.Error()
	}
	if code < 200 || code > 299 {
		return StatusFailed, "", fmt.Sprintf("开始播放返回 HTTP %d: %s", code, excerpt(payload))
	}

	unit := r.unit
	if unit <= 0 {
		unit = time.Second
	}
	ticker := time.NewTicker(unit)
	defer ticker.Stop()
	played := 0
	lastPosition := int64(0)
	for played < seconds {
		select {
		case <-ctx.Done():
			r.stopPlayback(context.WithoutCancel(ctx), c, token, playBody(itemID, playSessionID, lastPosition))
			return StatusFailed, "", "播放被中断: " + ctx.Err().Error()
		case <-ticker.C:
			played++
		}
		lastPosition = positionTicks(played, runTimeTicks)
		if played%progressEvery != 0 || played >= seconds {
			continue
		}
		code, payload, err = c.Request(ctx, http.MethodPost, sessionPath+"/Playing/Progress", query, token, mustJSON(playBody(itemID, playSessionID, lastPosition)), "application/json")
		if err != nil {
			r.stopPlayback(context.WithoutCancel(ctx), c, token, playBody(itemID, playSessionID, lastPosition))
			return StatusFailed, "", "上报播放进度失败: " + err.Error()
		}
		if code < 200 || code > 299 {
			r.stopPlayback(context.WithoutCancel(ctx), c, token, playBody(itemID, playSessionID, lastPosition))
			return StatusFailed, "", fmt.Sprintf("上报播放进度返回 HTTP %d: %s", code, excerpt(payload))
		}
	}

	code, payload, err = c.Request(ctx, http.MethodPost, sessionPath+"/Playing/Stopped", query, token, mustJSON(playBody(itemID, playSessionID, lastPosition)), "application/json")
	if err != nil {
		return StatusFailed, "", "停止播放失败: " + err.Error()
	}
	if code < 200 || code > 299 {
		return StatusFailed, "", fmt.Sprintf("停止播放返回 HTTP %d: %s", code, excerpt(payload))
	}
	detail := fmt.Sprintf("播放 %d 秒完成（item: %s）", seconds, itemID)
	if !verify {
		return StatusOK, detail + " · 未核验上游记账", ""
	}
	check := r.verifyPlayback(ctx, c, sess, itemID, before, beforeErr)
	if check.recorded {
		return StatusOK, detail + " · " + check.detail, ""
	}
	if check.checked {
		// The upstream answered and says nothing changed: this keepalive did not
		// do what it exists for, so report it instead of a green check mark.
		return StatusFailed, "", detail + " · " + check.detail
	}
	if ctx.Err() != nil {
		// The verification never got an answer because the run was cancelled;
		// calling that a success would hide an unverified keepalive.
		return StatusFailed, "", detail + " · 未能核验上游记账（" + ctx.Err().Error() + "）"
	}
	return StatusOK, detail + " · " + check.detail, ""
}

// playVerify is the outcome of asking the upstream whether the play counted.
type playVerify struct {
	// checked is true when the upstream answered the UserData read at all.
	checked bool
	// recorded is true when the play is visible in the account's UserData.
	recorded bool
	detail   string
}

// verifyPlayback re-reads the item's UserData after Stopped and compares it with
// the state before the session. Emby writes UserData asynchronously for some
// plugins, so one retry is attempted before calling it a miss. beforeErr holds
// the pre-play read error: without a trustworthy baseline no comparison is
// possible, and saying "not recorded" would be just as dishonest as saying
// "recorded".
func (r *Runner) verifyPlayback(ctx context.Context, c *upstream.Client, sess embySession, itemID string, before upstream.UserData, beforeErr error) playVerify {
	if sess.UserID == "" {
		return playVerify{detail: "未能核验：登录响应里没有用户 ID"}
	}
	if beforeErr != nil {
		return playVerify{detail: "无法核验上游记账（播放前状态读取失败: " + beforeErr.Error() + "）"}
	}
	after, err := c.ItemUserData(ctx, sess.Token, sess.UserID, itemID)
	if err != nil {
		if r.verifyDelay > 0 {
			sleepCtx(ctx, r.verifyDelay)
			after, err = c.ItemUserData(ctx, sess.Token, sess.UserID, itemID)
		}
		if err != nil {
			return playVerify{detail: "无法核验上游记账（" + err.Error() + "）"}
		}
	}
	if isRollback(after, before) {
		return playVerify{detail: "无法核验上游记账（读出回退，可能命中缓存）"}
	}
	recorded := isRecorded(after, before)
	if !recorded && r.verifyDelay > 0 {
		sleepCtx(ctx, r.verifyDelay)
		if retry, retryErr := c.ItemUserData(ctx, sess.Token, sess.UserID, itemID); retryErr == nil {
			if isRollback(retry, before) {
				return playVerify{detail: "无法核验上游记账（读出回退，可能命中缓存）"}
			}
			recorded = isRecorded(retry, before)
			after = retry
		}
	}
	if recorded {
		detail := fmt.Sprintf("上游已记账（播放 %d 次", after.PlayCount)
		if after.LastPlayedTS > 0 {
			detail += " · 最近 " + FormatUnix(after.LastPlayedTS)
		}
		return playVerify{checked: true, recorded: true, detail: detail + "）"}
	}
	detail := fmt.Sprintf("上游未记录本次播放（播放次数仍为 %d", before.PlayCount)
	if before.LastPlayedTS > 0 {
		detail += " · 最近仍是 " + FormatUnix(before.LastPlayedTS)
	}
	return playVerify{checked: true, recorded: false, detail: detail + "）"}
}

// isRollback reports a UserData read that went backwards relative to the
// pre-play baseline (a stale cache answering).
func isRollback(after, before upstream.UserData) bool {
	return after.PlayCount < before.PlayCount || after.LastPlayedTS < before.LastPlayedTS
}

// isRecorded reports whether after shows the play session. A rollback never
// counts.
func isRecorded(after, before upstream.UserData) bool {
	if isRollback(after, before) {
		return false
	}
	return after.PlayCount > before.PlayCount ||
		after.LastPlayedTS > before.LastPlayedTS ||
		(after.PositionTicks > 0 && before.PositionTicks == 0)
}

// sleepCtx waits for d unless the context ends first.
func sleepCtx(ctx context.Context, d time.Duration) {
	if d <= 0 {
		return
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
	case <-timer.C:
	}
}

// pickItem returns the first playable item and its runtime in Emby ticks.
//
// Two shapes are attempted because a keepalive only needs *a* session: the
// usual movie/episode library, then any audio/video item for accounts whose
// library is not a film library.
func pickItem(ctx context.Context, c *upstream.Client, sess embySession) (string, int64, string) {
	var lastErr string
	for _, includeTypes := range []string{"Movie,Episode", "Video,MusicVideo,Audio"} {
		id, ticks, errText := findItem(ctx, c, sess, includeTypes)
		if errText == "" {
			return id, ticks, ""
		}
		lastErr = errText
	}
	return "", 0, lastErr
}

// findItem lists candidate items of one type set and returns the first id.
func findItem(ctx context.Context, c *upstream.Client, sess embySession, includeTypes string) (string, int64, string) {
	query := url.Values{}
	query.Set("Recursive", "true")
	query.Set("IncludeItemTypes", includeTypes)
	query.Set("Limit", "5")
	query.Set("Fields", "RunTimeTicks")
	query.Set("SortBy", "Random")
	query.Set("api_key", sess.Token)
	endpoint := "/Items"
	if sess.UserID != "" {
		// The user scoped form is what a stock Emby accepts; the bare /Items form
		// is kept for servers that only expose the global listing.
		endpoint = upstream.UserItemsPath(sess.UserID)
	}
	code, payload, err := c.Request(ctx, http.MethodGet, endpoint, query, sess.Token, nil, "")
	if err != nil {
		return "", 0, "获取媒体列表失败: " + err.Error()
	}
	if (code < 200 || code > 299) && sess.UserID != "" {
		query.Set("UserId", sess.UserID)
		code, payload, err = c.Request(ctx, http.MethodGet, "/Items", query, sess.Token, nil, "")
		if err != nil {
			return "", 0, "获取媒体列表失败: " + err.Error()
		}
	}
	if code < 200 || code > 299 {
		return "", 0, fmt.Sprintf("获取媒体列表返回 HTTP %d: %s", code, excerpt(payload))
	}
	id := strings.TrimSpace(gjson.GetBytes(payload, "Items.0.Id").String())
	if id == "" {
		return "", 0, "媒体库没有可播放的 " + includeTypes + ": " + excerpt(payload)
	}
	return id, gjson.GetBytes(payload, "Items.0.RunTimeTicks").Int(), ""
}

// stopPlayback is a best-effort Stopped so a failed session does not linger on
// the upstream server.
func (r *Runner) stopPlayback(ctx context.Context, c *upstream.Client, token string, body map[string]any) {
	query := url.Values{}
	query.Set("api_key", token)
	c.Request(ctx, http.MethodPost, "/Sessions/Playing/Stopped", query, token, mustJSON(body), "application/json")
}

// newPlaySessionID returns a fresh opaque ID tying the Playing / Progress /
// Stopped reports of one keepalive playback together.
func newPlaySessionID() string {
	var buf [16]byte
	if _, err := rand.Read(buf[:]); err == nil {
		return hex.EncodeToString(buf[:])
	}
	return fmt.Sprintf("ka-%d", time.Now().UnixNano())
}

// playBody builds the Sessions/Playing payload. PlaySessionId is required by
// Emby-compatible servers and must stay identical across the whole session.
func playBody(itemID, playSessionID string, positionTicks int64) map[string]any {
	return map[string]any{
		"ItemId":        itemID,
		"PlaySessionId": playSessionID,
		"PositionTicks": positionTicks,
		"CanSeek":       false,
		"IsPaused":      false,
		"PlayMethod":    "DirectPlay",
	}
}

// mustJSON encodes a payload that is known to be encodable.
func mustJSON(v any) []byte {
	encoded, err := json.Marshal(v)
	if err != nil {
		return []byte("{}")
	}
	return encoded
}

// positionTicks converts elapsed playback seconds to Emby ticks, capped by the
// item runtime so progress never runs past the end of the media.
func positionTicks(seconds int, runTimeTicks int64) int64 {
	ticks := int64(seconds) * ticksPerSecond
	if runTimeTicks > 0 && ticks > runTimeTicks {
		return runTimeTicks
	}
	return ticks
}

// doCheckin performs the configured check-in request, with the configured
// method, body and headers.
func (r *Runner) doCheckin(ctx context.Context, rule storage.KeepaliveRule) (string, string, string) {
	now := r.now()
	target := strings.TrimSpace(ExpandTemplate(rule.URL, now))
	if target == "" {
		return StatusSkipped, "签到地址为空，已跳过", ""
	}
	method := strings.ToUpper(strings.TrimSpace(rule.Method))
	if method == "" {
		method = http.MethodGet
	}
	switch method {
	case http.MethodGet, http.MethodPost, http.MethodPut, http.MethodPatch, http.MethodDelete, http.MethodHead:
	default:
		return StatusFailed, "", "不支持的签到方法: " + method
	}
	body, contentType, err := EncodeRequestBody(rule, now)
	if err != nil {
		return StatusFailed, "", "请求体编码失败: " + err.Error()
	}
	bodyLabel := bodyLabelForContentType(contentType)
	headers := parseHeaderLines(ExpandTemplate(rule.Headers, now))
	code, payload, err := r.doRaw(ctx, method, target, body, contentType, headers)
	if err != nil {
		return StatusFailed, "", "签到请求失败: " + err.Error()
	}
	if code < 200 || code > 299 {
		detail := fmt.Sprintf("签到返回 HTTP %d: %s", code, excerpt(payload))
		if !isProbablyEmptyBody(body) {
			// Never echo the sent body: check-in payloads routinely carry tokens,
			// cookies and signatures and this detail is persisted and logged.
			detail += fmt.Sprintf("（已发送 %s 请求体 %dB）", bodyLabel, len(body))
		}
		return StatusFailed, "", detail
	}
	if kw := strings.TrimSpace(rule.ExpectKeyword); kw != "" && !bytes.Contains(payload, []byte(kw)) {
		return StatusFailed, "", "签到响应未包含关键词 " + kw + ": " + excerpt(payload)
	}
	detail := fmt.Sprintf("签到成功（HTTP %d）", code)
	if !isProbablyEmptyBody(body) {
		detail = fmt.Sprintf("签到成功（HTTP %d · %s %dB", code, bodyLabel, len(body))
		if len(headers) > 0 {
			detail += fmt.Sprintf(" · %d 个自定义头", len(headers))
		}
		detail += "）"
	} else if len(headers) > 0 {
		detail = fmt.Sprintf("签到成功（HTTP %d · %d 个自定义头）", code, len(headers))
	}
	return StatusOK, detail, ""
}

// doRaw issues one request with an arbitrary body and headers. It is separate
// from a JSON-only helper because a check-in body is often form encoded or plain text.
func (r *Runner) doRaw(ctx context.Context, method, target string, body []byte, contentType string, headers map[string]string) (int, []byte, error) {
	var reader io.Reader
	if len(body) > 0 {
		reader = bytes.NewReader(body)
	}
	req, err := http.NewRequestWithContext(ctx, method, target, reader)
	if err != nil {
		return 0, nil, err
	}
	req.Header.Set("User-Agent", embyUserAgent)
	req.Header.Set("Accept", "application/json")
	if len(body) > 0 && contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	for name, value := range headers {
		// net/http ignores a Header["Host"] entry; the Host header has to go
		// through req.Host (some check-in walls route on it).
		if strings.EqualFold(name, "Host") {
			req.Host = value
			continue
		}
		req.Header.Set(name, value)
	}
	client := r.client
	if client == nil {
		client = &http.Client{Timeout: requestTimeout}
	}
	resp, err := client.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close()
	const maxCheckinResponse = 1 << 20
	payload, err := io.ReadAll(io.LimitReader(resp.Body, maxCheckinResponse+1))
	if err != nil {
		return resp.StatusCode, payload, err
	}
	if len(payload) > maxCheckinResponse {
		return resp.StatusCode, payload[:maxCheckinResponse], errors.New("签到响应超过 1MB 上限")
	}
	return resp.StatusCode, payload, nil
}

// bodyLabelForContentType names the body shape actually sent, so an "auto"
// rule reports JSON or 表单 instead of the guess label.
func bodyLabelForContentType(contentType string) string {
	switch {
	case strings.HasPrefix(strings.ToLower(contentType), "application/json"):
		return BodyTypeLabel(BodyTypeJSON)
	case strings.HasPrefix(strings.ToLower(contentType), "application/x-www-form-urlencoded"):
		return BodyTypeLabel(BodyTypeForm)
	case contentType == "":
		return "无请求体"
	default:
		return BodyTypeLabel(BodyTypeRaw)
	}
}

// FormatUnix renders a unix-millisecond timestamp in the configured time zone.
func FormatUnix(ms int64) string {
	return localtime.FormatUnixMilli(ms, "2006-01-02 15:04")
}

// excerpt trims a response body for error messages.
func excerpt(payload []byte) string {
	text := strings.TrimSpace(string(payload))
	runes := []rune(text)
	if len(runes) > bodyExcerptLen {
		text = string(runes[:bodyExcerptLen]) + "…"
	}
	if text == "" {
		return "<empty>"
	}
	return text
}
