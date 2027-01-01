package keepalive

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"time"

	"embyproxy/internal/storage"
	"embyproxy/internal/upstream"

	"github.com/tidwall/gjson"
)

// checkItemSampleHowMany is how many items the diagnosis asks for; one would do,
// but a small page also proves the account can actually see a library.
const checkItemSampleHowMany = 3

// CheckStep is one row of the account diagnosis the panel renders.
type CheckStep struct {
	Name   string `json:"name"`
	OK     bool   `json:"ok"`
	Info   bool   `json:"info,omitempty"` // informational: never fails the report
	Status string `json:"status,omitempty"`
	Detail string `json:"detail,omitempty"`
	Ms     int64  `json:"ms"`
}

// CheckReport answers "can this account actually log in to this upstream?" one
// step at a time, so a failing keepalive run points at the broken hop instead of
// returning one opaque error.
type CheckReport struct {
	OK       bool        `json:"ok"`
	Target   string      `json:"target"`
	Steps    []CheckStep `json:"steps"`
	Error    string      `json:"error,omitempty"`
	UserID   string      `json:"userId,omitempty"`
	Items    int         `json:"items"`
	DeviceID string      `json:"deviceId,omitempty"`
	Profile  string      `json:"profile,omitempty"`
}

// CheckAccount walks reachability -> login -> library access for one node.
// It never writes state and never returns the token or the password.
func (r *Runner) CheckAccount(ctx context.Context, node storage.Node) CheckReport {
	return r.CheckAccountWithHeaders(ctx, node, "")
}

// CheckAccountWithHeaders is CheckAccount plus the rule's own headers, so the
// panel can verify a site that only answers requests carrying a Referer or a
// cookie before the operator saves the rule.
func (r *Runner) CheckAccountWithHeaders(ctx context.Context, node storage.Node, rawHeaders string) CheckReport {
	c := r.clientFor(node, storage.KeepaliveRule{Headers: rawHeaders})
	report := CheckReport{Target: c.Target(), Steps: make([]CheckStep, 0, 3)}
	snap := c.Identity()
	if snap.DeviceID != "" {
		report.DeviceID = snap.DeviceID
		report.Profile = snap.Label
	}
	if report.Target == "" {
		report.Error = "节点未配置上游地址"
		return report
	}
	report.Steps = append(report.Steps, r.checkReachable(ctx, c))
	if !report.Steps[0].OK {
		report.Error = report.Steps[0].Detail
		return report
	}
	if strings.TrimSpace(node.KeepaliveUser) == "" || node.KeepalivePass == "" {
		step := CheckStep{Name: "账号登录", Detail: "未配置保号账号或密码"}
		report.Steps = append(report.Steps, step)
		report.Error = step.Detail
		return report
	}
	loginStep, sess := r.checkLogin(ctx, c, node)
	report.Steps = append(report.Steps, loginStep)
	if !loginStep.OK {
		report.Error = loginStep.Detail
		return report
	}
	defer c.LogoutSession(ctx, sess.Token)
	report.UserID = sess.UserID
	itemStep, count := r.checkLibrary(ctx, c, sess)
	report.Steps = append(report.Steps, itemStep)
	report.Items = count
	report.OK = true
	return report
}

// checkReachable asks for the public server info: cheap, unauthenticated, and it
// proves DNS, TLS and the path prefix in one request.
func (r *Runner) checkReachable(ctx context.Context, c *upstream.Client) CheckStep {
	step := CheckStep{Name: "上游连通"}
	started := time.Now()
	code, payload, err := c.Request(ctx, http.MethodGet, "/System/Info/Public", nil, "", nil, "")
	step.Ms = time.Since(started).Milliseconds()
	if err != nil {
		step.Detail = "连接失败: " + err.Error()
		return step
	}
	step.Status = fmt.Sprintf("HTTP %d", code)
	if code < 200 || code > 299 {
		step.Detail = fmt.Sprintf("HTTP %d: %s", code, excerpt(payload))
		return step
	}
	name := strings.TrimSpace(gjson.GetBytes(payload, "ServerName").String())
	version := strings.TrimSpace(gjson.GetBytes(payload, "Version").String())
	switch {
	case name != "" && version != "":
		step.Detail = name + " · " + version
	case version != "":
		step.Detail = version
	case name != "":
		step.Detail = name
	default:
		step.Detail = "已连通（响应里没有 ServerName，可能不是标准 Emby）"
	}
	step.OK = true
	return step
}

// checkLogin performs the real AuthenticateByName call and turns the outcome
// into a step plus a usable session.
func (r *Runner) checkLogin(ctx context.Context, c *upstream.Client, node storage.Node) (CheckStep, embySession) {
	step := CheckStep{Name: "账号登录"}
	started := time.Now()
	sess, code, payload, err := c.Authenticate(ctx, node.KeepaliveUser, node.KeepalivePass)
	step.Ms = time.Since(started).Milliseconds()
	step.Status = fmt.Sprintf("HTTP %d", code)
	if err != nil {
		step.Detail = "登录请求失败: " + err.Error()
		return step, embySession{}
	}
	if code < 200 || code > 299 {
		step.Detail = loginHint(code, payload)
		return step, embySession{}
	}
	step.Detail = "登录成功"
	if sess.UserName != "" {
		step.Detail += "（" + sess.UserName + "）"
	}
	if note := identityNote(c); note != "" {
		step.Detail += " " + note
	}
	step.OK = true
	return step, embySession{Token: sess.Token, UserID: sess.UserID, UserName: sess.UserName}
}

// checkLibrary is informational: a login-only keepalive does not need a library,
// but a play rule does, and this is where an empty library shows up.
func (r *Runner) checkLibrary(ctx context.Context, c *upstream.Client, sess embySession) (CheckStep, int) {
	step := CheckStep{Name: "媒体库", Info: true}
	query := url.Values{}
	query.Set("Recursive", "true")
	query.Set("IncludeItemTypes", "Movie,Episode")
	query.Set("Limit", fmt.Sprintf("%d", checkItemSampleHowMany))
	query.Set("Fields", "RunTimeTicks")
	query.Set("api_key", sess.Token)
	endpoint := "/Items"
	if sess.UserID != "" {
		endpoint = upstream.UserItemsPath(sess.UserID)
	}
	started := time.Now()
	code, payload, err := c.Request(ctx, http.MethodGet, endpoint, query, sess.Token, nil, "")
	if err == nil && (code < 200 || code > 299) && endpoint != "/Items" {
		// Some forks only expose the global listing; the play rule falls back to
		// it, so the diagnosis must probe the same shape or it would report a
		// failure the play rule does not hit.
		query.Set("UserId", sess.UserID)
		code, payload, err = c.Request(ctx, http.MethodGet, "/Items", query, sess.Token, nil, "")
	}
	step.Ms = time.Since(started).Milliseconds()
	if err != nil {
		step.Detail = "媒体列表请求失败: " + err.Error()
		return step, 0
	}
	step.Status = fmt.Sprintf("HTTP %d", code)
	if code < 200 || code > 299 {
		step.Detail = fmt.Sprintf("HTTP %d: %s", code, excerpt(payload))
		return step, 0
	}
	total := int(gjson.GetBytes(payload, "TotalRecordCount").Int())
	if total == 0 {
		total = len(gjson.GetBytes(payload, "Items").Array())
	}
	if total == 0 {
		step.Detail = "该账号看不到任何 Movie/Episode，播放规则会失败（可改用登录规则，或填写条目 ID）"
		return step, 0
	}
	step.OK = true
	step.Detail = fmt.Sprintf("可见 %d 个条目", total)
	return step, total
}
