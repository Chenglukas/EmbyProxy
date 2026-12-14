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
	if _, errText := r.authenticate(ctx, node); errText != "" {
		return StatusFailed, "", errText
	}
	return StatusOK, "登录成功", ""
}

// authenticate performs POST /Users/AuthenticateByName and returns the token.
func (r *Runner) authenticate(ctx context.Context, node storage.Node) (string, string) {
	target := nodeTarget(node)
	body := map[string]string{"Username": node.KeepaliveUser, "Pw": node.KeepalivePass}
	code, payload, err := r.doJSON(ctx, http.MethodPost, target+"/Users/AuthenticateByName", embyAuthHeader(node), "", body)
	if err != nil {
		return "", "登录请求失败: " + err.Error()
	}
	if code < 200 || code > 299 {
		return "", fmt.Sprintf("登录返回 HTTP %d: %s", code, excerpt(payload))
	}
	token := strings.TrimSpace(gjson.GetBytes(payload, "AccessToken").String())
	if token == "" {
		return "", "登录响应缺少 AccessToken: " + excerpt(payload)
	}
	return token, ""
}

// doPlay runs a full playback session: identify an item, report Playing, post
// Progress every 10 seconds of playback, then Stopped.
func (r *Runner) doPlay(ctx context.Context, node storage.Node, rule storage.KeepaliveRule) (string, string, string) {
	target := nodeTarget(node)
	if target == "" {
		return StatusSkipped, "节点未配置 target，已跳过", ""
	}
	token, errText := r.authenticate(ctx, node)
	if errText != "" {
		return StatusFailed, "", errText
	}

	itemID := strings.TrimSpace(rule.ItemID)
	var runTimeTicks int64
	if itemID == "" {
		id, ticks, e := r.pickItem(ctx, target, token)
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
func (r *Runner) pickItem(ctx context.Context, target, token string) (string, int64, string) {
	query := url.Values{}
	query.Set("Recursive", "true")
	query.Set("IncludeItemTypes", "Movie,Episode")
	query.Set("Limit", "5")
	query.Set("Fields", "RunTimeTicks")
	query.Set("api_key", token)
	code, payload, err := r.doJSON(ctx, http.MethodGet, target+"/Items?"+query.Encode(), "", token, nil)
	if err != nil {
		return "", 0, "获取媒体列表失败: " + err.Error()
	}
	if code < 200 || code > 299 {
		return "", 0, fmt.Sprintf("获取媒体列表返回 HTTP %d: %s", code, excerpt(payload))
	}
	id := strings.TrimSpace(gjson.GetBytes(payload, "Items.0.Id").String())
	if id == "" {
		return "", 0, "媒体库没有可播放的 Movie/Episode: " + excerpt(payload)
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
	if method != http.MethodGet && method != http.MethodPost {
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
