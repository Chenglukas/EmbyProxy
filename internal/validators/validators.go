package validators

import (
	"fmt"
	"net/url"
	"regexp"
	"strconv"
	"strings"

	"embyproxy/internal/storage"
)

var NameRE = regexp.MustCompile(`(?i)^[a-z0-9_-]{1,32}$`)
var SecretRE = regexp.MustCompile(`^[^/?#\s]{0,128}$`)
var profileSet = map[string]bool{"yamby": true, "hills_android": true, "hills_windows": true}

type Result struct {
	Node  storage.Node
	Error string
}

func NormalizeName(value any) string {
	if value == nil {
		return ""
	}
	return strings.ToLower(strings.TrimSpace(fmt.Sprint(value)))
}

func ValidateName(value any) (string, string) {
	name := NormalizeName(value)
	if !NameRE.MatchString(name) {
		return "", "name 非法：仅允许 a-z / 0-9 / _ / -，长度 1~32"
	}
	return name, ""
}

func ValidateNodeInput(input map[string]any) Result {
	if input == nil {
		return Result{Error: "节点项不是对象"}
	}
	name, errText := ValidateName(input["name"])
	if errText != "" {
		return Result{Error: errText}
	}
	target, errText := ValidateTarget(asString(input["target"]))
	if errText != "" {
		return Result{Error: errText}
	}
	secret, errText := ValidateSecret(input["secret"])
	if errText != "" {
		return Result{Error: errText}
	}
	profile, errText := ValidateImpersonateProfile(input["impersonateProfile"])
	if errText != "" {
		return Result{Error: errText}
	}
	rank := optionalInt(input["rank"])
	hasImpersonate := hasKey(input, "impersonate")
	keepaliveMaxPerDay := 1
	if valuePresent(input["keepaliveMaxPerDay"]) {
		n := intValue(input["keepaliveMaxPerDay"])
		if n < 1 || n > 24 {
			return Result{Error: "保号每日提醒次数不合法（1~24）"}
		}
		keepaliveMaxPerDay = n
	}
	renewDays, errText := dayRange(input["renewDays"], "保号周期不合法（0~3650）")
	if errText != "" {
		return Result{Error: errText}
	}
	remindBeforeDays, errText := dayRange(input["remindBeforeDays"], "提前几天提醒不合法（0~3650）")
	if errText != "" {
		return Result{Error: errText}
	}
	keepaliveAt, errText := normalizeKeepaliveAt(input["keepaliveAt"])
	if errText != "" {
		return Result{Error: errText}
	}
	keepaliveChangeOnly := true
	if hasKey(input, "keepaliveChangeOnly") {
		keepaliveChangeOnly = ToBool(input["keepaliveChangeOnly"])
	}
	directPlay, errText := validateDirectPlay(input["directPlay"])
	if errText != "" {
		return Result{Error: errText}
	}
	keepaliveUser := truncate(strings.TrimSpace(asString(input["keepaliveUser"])), 128)
	keepalivePass := truncate(asString(input["keepalivePass"]), 256)
	rules, errText := validateKeepaliveRules(input["keepaliveRules"])
	if errText != "" {
		return Result{Error: errText}
	}
	if keepaliveUser == "" {
		for _, rule := range rules {
			if rule.Enabled && (rule.Kind == storage.KeepaliveKindLogin || rule.Kind == storage.KeepaliveKindPlay) {
				return Result{Error: "启用登录/播放保号规则时，需要填写该节点的保号账号"}
			}
		}
	}
	return Result{Node: storage.Node{
		DirectPlay:           directPlay,
		KeepaliveUser:        keepaliveUser,
		KeepalivePass:        keepalivePass,
		KeepaliveRules:       rules,
		Name:                 name,
		Target:               target,
		Fav:                  ToBool(input["fav"]),
		Rank:                 rank,
		Secret:               secret,
		Tag:                  truncate(strings.TrimSpace(asString(input["tag"])), 64),
		Note:                 truncate(strings.TrimSpace(asString(input["note"])), 64),
		DisplayName:          truncate(regexp.MustCompile(`\s+`).ReplaceAllString(strings.TrimSpace(asString(input["displayName"])), " "), 32),
		DirectExternal:       directPlay != storage.DirectPlaySmart && ToBool(input["directExternal"]),
		RenewDays:            renewDays,
		RemindBeforeDays:     remindBeforeDays,
		KeepaliveAt:          keepaliveAt,
		KeepaliveMaxPerDay:   keepaliveMaxPerDay,
		KeepaliveChangeOnly:  keepaliveChangeOnly,
		Impersonate:          !hasImpersonate || ToBool(input["impersonate"]),
		ImpersonateProfile:   profile,
		SharedDeviceIdentity: ToBool(input["sharedDeviceIdentity"]),
	}}
}

func ValidateTarget(value string) (string, string) {
	parts := storage.SplitTargets(value)
	if len(parts) == 0 {
		return "", "target 不能为空"
	}
	if len(parts) > 20 {
		return "", "target 数量过多（最多20）"
	}
	out := make([]string, 0, len(parts))
	seen := map[string]bool{}
	for _, target := range parts {
		if len(target) > 2048 {
			return "", "target 过长"
		}
		u, err := url.Parse(target)
		if err != nil || u.Scheme == "" || u.Host == "" {
			return "", "target 不是合法 URL: " + target
		}
		if !strings.EqualFold(u.Scheme, "http") && !strings.EqualFold(u.Scheme, "https") {
			return "", "target 只允许 http/https"
		}
		clean := strings.TrimRight(target, "/")
		if !seen[clean] {
			seen[clean] = true
			out = append(out, clean)
		}
	}
	return strings.Join(out, "\n"), ""
}

func ValidateSecret(value any) (string, string) {
	secret := strings.TrimSpace(asString(value))
	if !SecretRE.MatchString(secret) {
		return "", "secret 非法：不能包含 / ? # 或空白字符，最长128"
	}
	return secret, ""
}

func ValidateTag(value any) string {
	return truncate(strings.TrimSpace(asString(value)), 64)
}

func ValidateImpersonateProfile(value any) (string, string) {
	profile := strings.ToLower(strings.TrimSpace(asString(value)))
	if profile == "" {
		profile = "yamby"
	}
	if !profileSet[profile] {
		return "", "伪装身份仅支持 yamby/hills_android/hills_windows"
	}
	return profile, ""
}

func ToBool(value any) bool {
	switch v := value.(type) {
	case bool:
		return v
	case int:
		return v != 0
	case int64:
		return v != 0
	case float64:
		return v != 0
	case string:
		s := strings.ToLower(strings.TrimSpace(v))
		return s == "1" || s == "true" || s == "yes" || s == "on"
	default:
		return false
	}
}

func dayRange(value any, errText string) (int, string) {
	if !valuePresent(value) {
		return 0, ""
	}
	n := intValue(value)
	if n < 0 || n > 3650 {
		return 0, errText
	}
	return n, ""
}

func normalizeKeepaliveAt(value any) (string, string) {
	raw := strings.TrimSpace(asString(value))
	if raw == "" {
		return "", ""
	}
	replacer := strings.NewReplacer(" ", "", "　", "", "：", ":", "．", ":", "。", ":")
	s := replacer.Replace(raw)
	s = normalizeFullWidthDigits(s)
	m := regexp.MustCompile(`^(\d{1,2}):(\d{1,2})(?::(\d{1,2})(\.\d+)?)?$`).FindStringSubmatch(s)
	if len(m) == 0 {
		m = regexp.MustCompile(`(\d{1,2})\D+(\d{1,2})`).FindStringSubmatch(s)
	}
	if len(m) == 0 {
		return "", "keepaliveAt 格式不合法，示例：03:00"
	}
	// Clamping silently turned "99:99" into 23:59, so a typo in the time window
	// quietly became "run until the end of the day" instead of an error.
	hh, mm := intString(m[1]), intString(m[2])
	if hh < 0 || hh > 23 || mm < 0 || mm > 59 {
		return "", "keepaliveAt 取值超出范围（小时 0~23、分钟 0~59）"
	}
	return fmt.Sprintf("%02d:%02d", hh, mm), ""
}

func normalizeFullWidthDigits(value string) string {
	return strings.Map(func(r rune) rune {
		if r >= '０' && r <= '９' {
			return r - '０' + '0'
		}
		return r
	}, value)
}

func optionalInt(value any) *int {
	if !valuePresent(value) {
		return nil
	}
	n := intValue(value)
	return &n
}

func intValue(value any) int {
	switch v := value.(type) {
	case int:
		return v
	case int64:
		return int(v)
	case float64:
		return int(v)
	case string:
		n, _ := strconv.Atoi(strings.TrimSpace(v))
		return n
	default:
		return 0
	}
}

func intString(value string) int {
	n, _ := strconv.Atoi(value)
	return n
}

func clamp(value, minValue, maxValue int) int {
	if value < minValue {
		return minValue
	}
	if value > maxValue {
		return maxValue
	}
	return value
}

func truncate(value string, max int) string {
	if len(value) > max {
		return value[:max]
	}
	return value
}

func asString(value any) string {
	if value == nil {
		return ""
	}
	return fmt.Sprint(value)
}

func valuePresent(value any) bool {
	return value != nil && strings.TrimSpace(asString(value)) != ""
}

func hasKey(m map[string]any, key string) bool {
	_, ok := m[key]
	return ok
}

// validateDirectPlay normalizes the per-node direct-play policy. An unknown value
// falls back to proxy so a stale UI cannot silently stop proxying a node that
// only the proxy can reach.
func validateDirectPlay(value any) (string, string) {
	switch strings.ToLower(strings.TrimSpace(asString(value))) {
	case "", storage.DirectPlayProxy:
		return storage.DirectPlayProxy, ""
	case storage.DirectPlayAuto:
		return storage.DirectPlayAuto, ""
	case storage.DirectPlayRedirect:
		return storage.DirectPlayRedirect, ""
	case storage.DirectPlaySmart:
		return storage.DirectPlaySmart, ""
	default:
		return "", "直链策略只能是 proxy / auto / redirect / smart"
	}
}

// validateKeepaliveRules parses the keepalive rule list of one node. Rule ids are
// generated when missing so the scheduler always has a stable key, and each rule
// is checked against the fields its kind actually uses.
func validateKeepaliveRules(value any) ([]storage.KeepaliveRule, string) {
	if value == nil {
		return nil, ""
	}
	items, ok := value.([]any)
	if !ok {
		return nil, "keepaliveRules 必须是数组"
	}
	if len(items) == 0 {
		return nil, ""
	}
	if len(items) > 20 {
		return nil, "保号规则最多 20 条"
	}
	out := make([]storage.KeepaliveRule, 0, len(items))
	seen := map[string]struct{}{}
	for i, item := range items {
		raw, ok := item.(map[string]any)
		if !ok {
			return nil, fmt.Sprintf("第 %d 条保号规则不是对象", i+1)
		}
		rule := storage.KeepaliveRule{
			ID:            truncate(strings.TrimSpace(asString(raw["id"])), 32),
			Kind:          strings.ToLower(strings.TrimSpace(asString(raw["kind"]))),
			Enabled:       ToBool(raw["enabled"]),
			Mode:          strings.ToLower(strings.TrimSpace(asString(raw["mode"]))),
			EveryDays:     intValue(raw["everyDays"]),
			EveryHours:    intValue(raw["everyHours"]),
			At:            strings.TrimSpace(asString(raw["at"])),
			Until:         strings.TrimSpace(asString(raw["until"])),
			PlaySeconds:   intValue(raw["playSeconds"]),
			ItemID:        truncate(strings.TrimSpace(asString(raw["itemId"])), 64),
			URL:           truncate(strings.TrimSpace(asString(raw["url"])), 512),
			Method:        strings.ToUpper(strings.TrimSpace(asString(raw["method"]))),
			ExpectKeyword: truncate(strings.TrimSpace(asString(raw["expectKeyword"])), 128),
		}
		if rawVerify, ok := raw["verify"]; ok && rawVerify != nil {
			verify := ToBool(rawVerify)
			rule.Verify = &verify
		}
		body := asString(raw["body"])
		if len(body) > 64*1024 {
			return nil, fmt.Sprintf("第 %d 条保号规则的请求体过长（上限 64KB）", i+1)
		}
		rule.Body = body
		switch strings.ToLower(strings.TrimSpace(asString(raw["bodyType"]))) {
		case "", "auto":
			rule.BodyType = "auto"
		case "json", "application/json":
			rule.BodyType = "json"
		case "form", "form-urlencoded", "urlencoded", "application/x-www-form-urlencoded":
			rule.BodyType = "form"
		case "raw", "text":
			rule.BodyType = "raw"
		default:
			return nil, fmt.Sprintf("第 %d 条保号规则的请求体类型只能是 auto / json / form / raw", i+1)
		}
		headers, ok := validateKeepaliveHeaders(asString(raw["headers"]))
		if !ok {
			return nil, fmt.Sprintf("第 %d 条保号规则的请求头格式不合法（每行 name: value）", i+1)
		}
		rule.Headers = headers
		if rule.ID == "" || !regexp.MustCompile(`^[a-zA-Z0-9_-]{1,32}$`).MatchString(rule.ID) {
			rule.ID = fmt.Sprintf("r%d", i+1)
		}
		if _, dup := seen[rule.ID]; dup {
			return nil, fmt.Sprintf("保号规则 ID 重复: %s", rule.ID)
		}
		seen[rule.ID] = struct{}{}
		if rule.At == "" {
			rule.At = "00:00"
		}
		at, errText := normalizeKeepaliveAt(rule.At)
		if errText != "" {
			return nil, fmt.Sprintf("第 %d 条保号规则的时间不合法", i+1)
		}
		rule.At = at
		switch rule.Mode {
		case "":
			// Rules written before Mode existed carried an interval plus an
			// optional daily window, which is exactly what "window" means.
			rule.Mode = storage.KeepaliveModeWindow
		case storage.KeepaliveModeInterval, storage.KeepaliveModeDaily, storage.KeepaliveModeWindow:
		default:
			return nil, fmt.Sprintf("第 %d 条保号规则的执行方式只能是 interval / daily / window", i+1)
		}
		if rule.Until != "" {
			until, untilErr := normalizeKeepaliveAt(rule.Until)
			if untilErr != "" {
				return nil, fmt.Sprintf("第 %d 条保号规则的时间段结束时间不合法", i+1)
			}
			rule.Until = until
			// A window that ends where it starts is the same as "no window end",
			// and storing it would make the rule look like a 24h cross-midnight run.
			if rule.Until == rule.At {
				rule.Until = ""
			}
		}
		if rule.Mode == storage.KeepaliveModeDaily {
			// "Every day at At" has no window to close.
			rule.Until = ""
		}
		if rule.EveryDays < 0 || rule.EveryDays > 365 {
			return nil, fmt.Sprintf("第 %d 条保号规则的间隔天数不合法（0~365）", i+1)
		}
		if rule.EveryHours < 0 || rule.EveryHours > 23 {
			return nil, fmt.Sprintf("第 %d 条保号规则的间隔小时不合法（0~23）", i+1)
		}
		if rule.Mode != storage.KeepaliveModeDaily && rule.EveryDays == 0 && rule.EveryHours == 0 {
			// "Every 0 days 0 hours" would be a busy loop; fall back to daily.
			rule.EveryDays = 1
		}
		switch rule.Kind {
		case storage.KeepaliveKindLogin:
		case storage.KeepaliveKindPlay:
			if rule.PlaySeconds <= 0 {
				rule.PlaySeconds = 120
			}
			if rule.PlaySeconds < 5 || rule.PlaySeconds > 3600 {
				return nil, fmt.Sprintf("第 %d 条保号规则的播放时长不合法（5~3600 秒）", i+1)
			}
		case storage.KeepaliveKindCheckin:
			if rule.URL == "" {
				return nil, fmt.Sprintf("第 %d 条签到规则缺少 URL", i+1)
			}
			u, err := url.Parse(rule.URL)
			if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
				return nil, fmt.Sprintf("第 %d 条签到规则的 URL 不合法", i+1)
			}
			if rule.Method == "" {
				rule.Method = "GET"
			}
			switch rule.Method {
			case "GET", "POST", "PUT", "PATCH", "DELETE", "HEAD":
			default:
				return nil, fmt.Sprintf("第 %d 条签到规则的请求方法只能是 GET / POST / PUT / PATCH / DELETE / HEAD", i+1)
			}
		default:
			return nil, fmt.Sprintf("第 %d 条保号规则的类型只能是 login / play / checkin", i+1)
		}
		out = append(out, rule)
	}
	return out, ""
}

// validateKeepaliveHeaders checks the "Name: value" header block of a keepalive
// rule and normalizes it to one canonical line per header. Text that the sender
// would silently skip is reported back instead of being stored and then ignored.
func validateKeepaliveHeaders(input string) (string, bool) {
	if strings.TrimSpace(input) == "" {
		return "", true
	}
	lines := strings.Split(strings.ReplaceAll(input, "\r\n", "\n"), "\n")
	out := make([]string, 0, len(lines))
	for _, line := range lines {
		line = strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(line), "\\"))
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		sep := strings.IndexAny(line, ":=")
		if sep <= 0 {
			return "", false
		}
		name := strings.TrimSpace(line[:sep])
		if !isHeaderToken(name) {
			return "", false
		}
		value := strings.TrimSpace(line[sep+1:])
		if len(value) >= 2 && (value[0] == '"' || value[0] == '\'') && value[len(value)-1] == value[0] {
			value = value[1 : len(value)-1]
		}
		for _, r := range value {
			if (r < 0x20 && r != '\t') || r == 0x7f {
				return "", false
			}
		}
		out = append(out, name+": "+value)
		if len(out) > 50 {
			return "", false
		}
	}
	joined := strings.Join(out, "\n")
	if len(joined) > 8*1024 {
		return "", false
	}
	return joined, true
}

// isHeaderToken reports whether name is an RFC 7230 token.
func isHeaderToken(name string) bool {
	if name == "" {
		return false
	}
	for _, r := range name {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9':
		case strings.ContainsRune("!#$%&'*+-.^_`|~", r):
		default:
			return false
		}
	}
	return true
}
