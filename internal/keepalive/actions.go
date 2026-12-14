package keepalive

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"embyproxy/internal/storage"

	"github.com/tidwall/gjson"
)

// bodyExcerptLen is how much of an unexpected response body is kept in errors.
const bodyExcerptLen = 200

// execute dispatches one rule and returns (status, detail, errorText).
func (r *Runner) execute(ctx context.Context, node storage.Node, rule storage.KeepaliveRule) (string, string, string) {
	switch strings.ToLower(strings.TrimSpace(rule.Kind)) {
	case storage.KeepaliveKindLogin:
		return r.doLogin(ctx, node)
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
	for _, line := range strings.Split(node.Target, "\n") {
		line = strings.TrimSpace(line)
		if line != "" {
			return strings.TrimRight(line, "/")
		}
	}
	return ""
}

// embyAuthHeader mirrors the header a real Emby client sends on login.
func embyAuthHeader(node storage.Node) string {
	device := strings.ToLower(strings.TrimSpace(node.Name))
	var b strings.Builder
	b.WriteString(`MediaBrowser Client="EmbyProxy", Device="Keepalive", DeviceId="keepalive-`)
	b.WriteString(device)
	b.WriteString(`", Version="1.0"`)
	return b.String()
}

// doLogin authenticates once and reports success.
func (r *Runner) doLogin(ctx context.Context, node storage.Node) (string, string, string) {
	if nodeTarget(node) == "" {
		return StatusSkipped, "节点未配置 target，已跳过", ""
	}
	if strings.TrimSpace(node.KeepaliveUser) == "" || node.KeepalivePass == "" {
		return StatusFailed, "", "节点未配置保号账号或密码"
	}
	sess, errText := r.authenticate(ctx, node)
	if errText != "" {
		return StatusFailed, "", errText
	}
	detail := "登录成功"
	if sess.UserID != "" {
		detail = "登录成功（用户 " + sess.UserID + "）"
	}
	return StatusOK, detail, ""
}

// embySession is what a successful login yields. UserID matters because the item
// listing endpoints are user scoped on most servers: /Items without a user is
// rejected with 400 on a stock Emby, which used to make every play rule fail.
type embySession struct {
	Token  string
	UserID string
}

// authenticate performs POST /Users/AuthenticateByName and returns the session.
func (r *Runner) authenticate(ctx context.Context, node storage.Node) (embySession, string) {
	target := nodeTarget(node)
	body := map[string]string{"Username": node.KeepaliveUser, "Pw": node.KeepalivePass}
	code, payload, err := r.doJSON(ctx, http.MethodPost, target+"/Users/AuthenticateByName", embyAuthHeader(node), "", body)
	if err != nil {
		return embySession{}, "登录请求失败: " + err.Error()
	}
	if code < 200 || code > 299 {
		return embySession{}, fmt.Sprintf("登录返回 HTTP %d: %s", code, loginHint(code, payload))
	}
	token := strings.TrimSpace(gjson.GetBytes(payload, "AccessToken").String())
	if token == "" {
		return embySession{}, "登录响应缺少 AccessToken: " + excerpt(payload)
	}
	return embySession{
		Token:  token,
		UserID: strings.TrimSpace(gjson.GetBytes(payload, "User.Id").String()),
	}, ""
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
// Progress every 10 seconds of playback, then Stopped.
func (r *Runner) doPlay(ctx context.Context, node storage.Node, rule storage.KeepaliveRule) (string, string, string) {
	target := nodeTarget(node)
	if target == "" {
		return StatusSkipped, "节点未配置 target，已跳过", ""
	}
	sess, errText := r.authenticate(ctx, node)
	if errText != "" {
		return StatusFailed, "", errText
	}
	token := sess.Token

	itemID := strings.TrimSpace(rule.ItemID)
	var runTimeTicks int64
	if itemID == "" {
		id, ticks, e := r.pickItem(ctx, target, sess)
		if e != "" {
			return StatusFailed, "", e
		}
		itemID, runTimeTicks = id, ticks
	}

	seconds := playSeconds(rule)
	sessionURL := target + "/Sessions"

	code, payload, err := r.doJSON(ctx, http.MethodPost, sessionURL+"/Playing?api_key="+url.QueryEscape(token), "", token, playBody(itemID, 0))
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
			r.stopPlayback(context.WithoutCancel(ctx), sessionURL, token, playBody(itemID, lastPosition))
			return StatusFailed, "", "播放被中断: " + ctx.Err().Error()
		case <-ticker.C:
			played++
		}
		lastPosition = positionTicks(played, runTimeTicks)
		if played%progressEvery != 0 || played >= seconds {
			continue
		}
		code, payload, err = r.doJSON(ctx, http.MethodPost, sessionURL+"/Playing/Progress?api_key="+url.QueryEscape(token), "", token, playBody(itemID, lastPosition))
		if err != nil {
			r.stopPlayback(context.WithoutCancel(ctx), sessionURL, token, playBody(itemID, lastPosition))
			return StatusFailed, "", "上报播放进度失败: " + err.Error()
		}
		if code < 200 || code > 299 {
			r.stopPlayback(context.WithoutCancel(ctx), sessionURL, token, playBody(itemID, lastPosition))
			return StatusFailed, "", fmt.Sprintf("上报播放进度返回 HTTP %d: %s", code, excerpt(payload))
		}
	}

	code, payload, err = r.doJSON(ctx, http.MethodPost, sessionURL+"/Playing/Stopped?api_key="+url.QueryEscape(token), "", token, playBody(itemID, lastPosition))
	if err != nil {
		return StatusFailed, "", "停止播放失败: " + err.Error()
	}
	if code < 200 || code > 299 {
		return StatusFailed, "", fmt.Sprintf("停止播放返回 HTTP %d: %s", code, excerpt(payload))
	}
	return StatusOK, fmt.Sprintf("播放 %d 秒完成（item: %s）", seconds, itemID), ""
}

// pickItem returns the first playable item and its runtime in Emby ticks.
//
// Two shapes are attempted because a keepalive only needs *a* session: the
// usual movie/episode library, then any audio/video item for accounts whose
// library is not a film library.
func (r *Runner) pickItem(ctx context.Context, target string, sess embySession) (string, int64, string) {
	var lastErr string
	for _, includeTypes := range []string{"Movie,Episode", "Video,MusicVideo,Audio"} {
		id, ticks, errText := r.findItem(ctx, target, sess, includeTypes)
		if errText == "" {
			return id, ticks, ""
		}
		lastErr = errText
	}
	return "", 0, lastErr
}

// findItem lists candidate items of one type set and returns the first id.
func (r *Runner) findItem(ctx context.Context, target string, sess embySession, includeTypes string) (string, int64, string) {
	query := url.Values{}
	query.Set("Recursive", "true")
	query.Set("IncludeItemTypes", includeTypes)
	query.Set("Limit", "5")
	query.Set("Fields", "RunTimeTicks")
	query.Set("SortBy", "Random")
	query.Set("api_key", sess.Token)
	endpoint := target + "/Items"
	if sess.UserID != "" {
		// The user scoped form is what a stock Emby accepts; the bare /Items form
		// is kept for servers that only expose the global listing.
		endpoint = target + "/Users/" + url.PathEscape(sess.UserID) + "/Items"
	}
	code, payload, err := r.doJSON(ctx, http.MethodGet, endpoint+"?"+query.Encode(), "", sess.Token, nil)
	if err != nil {
		return "", 0, "获取媒体列表失败: " + err.Error()
	}
	if (code < 200 || code > 299) && sess.UserID != "" {
		query.Set("UserId", sess.UserID)
		code, payload, err = r.doJSON(ctx, http.MethodGet, target+"/Items?"+query.Encode(), "", sess.Token, nil)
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
func (r *Runner) stopPlayback(ctx context.Context, sessionURL, token string, body map[string]any) {
	r.doJSON(ctx, http.MethodPost, sessionURL+"/Playing/Stopped?api_key="+url.QueryEscape(token), "", token, body)
}

// playBody builds the Sessions/Playing payload.
func playBody(itemID string, positionTicks int64) map[string]any {
	return map[string]any{
		"ItemId":        itemID,
		"PositionTicks": positionTicks,
		"CanSeek":       false,
		"IsPaused":      false,
		"PlayMethod":    "DirectPlay",
	}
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

// doCheckin performs the configured check-in request.
func (r *Runner) doCheckin(ctx context.Context, rule storage.KeepaliveRule) (string, string, string) {
	target := strings.TrimSpace(rule.URL)
	if target == "" {
		return StatusSkipped, "签到地址为空，已跳过", ""
	}
	method := strings.ToUpper(strings.TrimSpace(rule.Method))
	if method == "" {
		method = http.MethodGet
	}
	switch method {
	case http.MethodGet, http.MethodPost, http.MethodPut, http.MethodHead:
	default:
		return StatusFailed, "", "不支持的签到方法: " + method
	}
	code, payload, err := r.doJSON(ctx, method, target, "", "", nil)
	if err != nil {
		return StatusFailed, "", "签到请求失败: " + err.Error()
	}
	if code < 200 || code > 299 {
		return StatusFailed, "", fmt.Sprintf("签到返回 HTTP %d: %s", code, excerpt(payload))
	}
	if kw := strings.TrimSpace(rule.ExpectKeyword); kw != "" && !bytes.Contains(payload, []byte(kw)) {
		return StatusFailed, "", "签到响应未包含关键词 " + kw + ": " + excerpt(payload)
	}
	return StatusOK, fmt.Sprintf("签到成功（HTTP %d）", code), ""
}

// doJSON issues one request and returns status code plus a bounded body.
// authHeader, when non-empty, is sent as X-Emby-Authorization; token, when
// non-empty, as X-Emby-Token.
func (r *Runner) doJSON(ctx context.Context, method, target, authHeader, token string, body any) (int, []byte, error) {
	var reader io.Reader
	if body != nil {
		encoded, err := json.Marshal(body)
		if err != nil {
			return 0, nil, err
		}
		reader = bytes.NewReader(encoded)
	}
	req, err := http.NewRequestWithContext(ctx, method, target, reader)
	if err != nil {
		return 0, nil, err
	}
	req.Header.Set("User-Agent", embyUserAgent)
	req.Header.Set("Accept", "application/json")
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if authHeader != "" {
		req.Header.Set("X-Emby-Authorization", authHeader)
	}
	if token != "" {
		req.Header.Set("X-Emby-Token", token)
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
	payload, err := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
	if err != nil {
		return resp.StatusCode, payload, err
	}
	return resp.StatusCode, payload, nil
}

// excerpt trims a response body for error messages.
func excerpt(payload []byte) string {
	text := strings.TrimSpace(string(payload))
	if len(text) > bodyExcerptLen {
		text = text[:bodyExcerptLen] + "…"
	}
	if text == "" {
		return "<empty>"
	}
	return text
}
