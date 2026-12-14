package keepalive

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"time"

	"embyproxy/internal/storage"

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
	OK     bool        `json:"ok"`
	Target string      `json:"target"`
	Steps  []CheckStep `json:"steps"`
	Error  string      `json:"error,omitempty"`
	UserID string      `json:"userId,omitempty"`
	Items  int         `json:"items"`
}

// CheckAccount walks reachability -> login -> library access for one node.
// It never writes state and never returns the token or the password.
func (r *Runner) CheckAccount(ctx context.Context, node storage.Node) CheckReport {
	report := CheckReport{Target: nodeTarget(node), Steps: make([]CheckStep, 0, 3)}
	if report.Target == "" {
		report.Error = "节点未配置上游地址"
		return report
	}
	report.Steps = append(report.Steps, r.checkReachable(ctx, report.Target))
	if !report.Steps[0].OK {
		report.Error = report.Steps[0].Detail
		return report
	}
	if strings.TrimSpace(node.KeepaliveUser) == "" || node.KeepalivePass == "" {
		step := CheckStep{Name: "账号登录", Status: "", Detail: "未配置保号账号或密码"}
		report.Steps = append(report.Steps, step)
		report.Error = step.Detail
		return report
	}
	loginStep, sess := r.checkLogin(ctx, node)
	report.Steps = append(report.Steps, loginStep)
	if !loginStep.OK {
		report.Error = loginStep.Detail
		return report
	}
	report.UserID = sess.UserID
	itemStep, count := r.checkLibrary(ctx, report.Target, sess)
	report.Steps = append(report.Steps, itemStep)
	report.Items = count
	report.OK = true
	return report
}

// checkReachable asks for the public server info: cheap, unauthenticated, and it
// proves DNS, TLS and the path prefix in one request.
func (r *Runner) checkReachable(ctx context.Context, target string) CheckStep {
	step := CheckStep{Name: "上游连通"}
	started := time.Now()
	code, payload, err := r.doJSON(ctx, http.MethodGet, target+"/System/Info/Public", "", "", nil)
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
func (r *Runner) checkLogin(ctx context.Context, node storage.Node) (CheckStep, embySession) {
	step := CheckStep{Name: "账号登录"}
	target := nodeTarget(node)
	started := time.Now()
	body := map[string]string{"Username": node.KeepaliveUser, "Pw": node.KeepalivePass}
	code, payload, err := r.doJSON(ctx, http.MethodPost, target+"/Users/AuthenticateByName", embyAuthHeader(node), "", body)
	step.Ms = time.Since(started).Milliseconds()
	if err != nil {
		step.Detail = "登录请求失败: " + err.Error()
		return step, embySession{}
	}
	step.Status = fmt.Sprintf("HTTP %d", code)
	if code < 200 || code > 299 {
		step.Detail = loginHint(code, payload)
		return step, embySession{}
	}
	token := strings.TrimSpace(gjson.GetBytes(payload, "AccessToken").String())
	if token == "" {
		step.Detail = "登录响应缺少 AccessToken: " + excerpt(payload)
		return step, embySession{}
	}
	user := strings.TrimSpace(gjson.GetBytes(payload, "User.Name").String())
	userID := strings.TrimSpace(gjson.GetBytes(payload, "User.Id").String())
	step.Detail = "登录成功"
	if user != "" {
		step.Detail += "（" + user + "）"
	}
	step.OK = true
	return step, embySession{Token: token, UserID: userID}
}

// checkLibrary is informational: a login-only keepalive does not need a library,
// but a play rule does, and this is where an empty library shows up.
func (r *Runner) checkLibrary(ctx context.Context, target string, sess embySession) (CheckStep, int) {
	step := CheckStep{Name: "媒体库", Info: true}
	query := url.Values{}
	query.Set("Recursive", "true")
	query.Set("IncludeItemTypes", "Movie,Episode")
	query.Set("Limit", fmt.Sprintf("%d", checkItemSampleHowMany))
	query.Set("Fields", "RunTimeTicks")
	query.Set("api_key", sess.Token)
	endpoint := target + "/Items"
	if sess.UserID != "" {
		endpoint = target + "/Users/" + url.PathEscape(sess.UserID) + "/Items"
	}
	started := time.Now()
	code, payload, err := r.doJSON(ctx, http.MethodGet, endpoint+"?"+query.Encode(), "", sess.Token, nil)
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
