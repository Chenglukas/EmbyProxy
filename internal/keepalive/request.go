package keepalive

import (
	"bytes"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/textproto"
	"net/url"
	"sort"
	"strings"
	"time"

	"embyproxy/internal/storage"
)

// Request body shapes a check-in rule may declare. "auto" (the default) picks
// json / form from the body itself, so pasting either a JSON document or a
// query string just works.
const (
	BodyTypeAuto = "auto"
	BodyTypeJSON = "json"
	BodyTypeForm = "form"
	BodyTypeRaw  = "raw"
)

// BodyTypeLabel renders a body type for the panel/report.
func BodyTypeLabel(value string) string {
	switch NormalizeBodyType(value) {
	case BodyTypeJSON:
		return "JSON"
	case BodyTypeForm:
		return "表单"
	case BodyTypeRaw:
		return "原始文本"
	default:
		return "自动识别"
	}
}

// NormalizeBodyType maps an unknown/empty body type to "auto".
func NormalizeBodyType(value string) string {
	switch strings.ToLower(strings.TrimSpace(value)) {
	case BodyTypeJSON, "application/json":
		return BodyTypeJSON
	case BodyTypeForm, "form-urlencoded", "urlencoded", "application/x-www-form-urlencoded":
		return BodyTypeForm
	case BodyTypeRaw, "text":
		return BodyTypeRaw
	default:
		return BodyTypeAuto
	}
}

// parseHeaderLines reads "Name: value" (or "Name=value") lines into a map.
// Blank lines and #comments are ignored, so a pasted cURL header block works.
// Names are stored in canonical MIME form: a header repeated with different
// casing overwrites the earlier value instead of producing two conflicting keys.
func parseHeaderLines(input string) map[string]string {
	out := map[string]string{}
	for _, line := range strings.Split(input, "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		line = strings.TrimSpace(strings.TrimSuffix(line, "\\"))
		if line == "" {
			continue
		}
		sep := strings.IndexAny(line, ":=")
		if sep <= 0 {
			continue
		}
		name := strings.TrimSpace(line[:sep])
		if !validHeaderName(name) {
			continue
		}
		value := strings.TrimSpace(line[sep+1:])
		// A pasted cURL header is quoted: -H 'x: y'. Strip one matching layer
		// of quotes only, so a value that itself contains quotes survives.
		if len(value) >= 2 && (value[0] == '"' || value[0] == '\'') && value[len(value)-1] == value[0] {
			value = value[1 : len(value)-1]
		}
		out[textproto.CanonicalMIMEHeaderKey(name)] = value
	}
	return out
}

// validHeaderName reports whether name is an RFC 7230 token, which is what
// net/http will accept as a header field name.
func validHeaderName(name string) bool {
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

// headerNames lists configured header names in a stable order (for the UI).
func headerNames(headers map[string]string) []string {
	names := make([]string, 0, len(headers))
	for name := range headers {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}

// templateTokens are the placeholders a check-in body may use. A daily check-in
// signature usually needs a fresh timestamp or nonce, which is exactly what a
// static body cannot carry.
var templateTokens = map[string]func(time.Time) string{
	"unix": func(now time.Time) string { return itoa(now.Unix()) },
	"ms":   func(now time.Time) string { return itoa(now.UnixMilli()) },
	"date": func(now time.Time) string { return now.Format("2006-01-02") },
	"datetime": func(now time.Time) string {
		return now.Format("2006-01-02 15:04:05")
	},
	"iso":      func(now time.Time) string { return now.Format(time.RFC3339) },
	"yyyymmdd": func(now time.Time) string { return now.Format("20060102") },
	"uuid":     func(time.Time) string { return randomHex32() },
}

// ExpandTemplate replaces {{token}} placeholders. Unknown tokens are left alone
// so a body that legitimately contains braces is not corrupted.
func ExpandTemplate(input string, now time.Time) string {
	if !strings.Contains(input, "{{") {
		return input
	}
	out := input
	for name, value := range templateTokens {
		out = strings.ReplaceAll(out, "{{"+name+"}}", value(now))
	}
	return out
}

func randomHex32() string {
	buf := make([]byte, 16)
	if _, err := rand.Read(buf); err != nil {
		return strings.Repeat("0", 32)
	}
	return hex.EncodeToString(buf)
}

func itoa(v int64) string {
	if v == 0 {
		return "0"
	}
	neg := v < 0
	if neg {
		v = -v
	}
	var digits [20]byte
	i := len(digits)
	for v > 0 {
		i--
		digits[i] = byte('0' + v%10)
		v /= 10
	}
	if neg {
		i--
		digits[i] = '-'
	}
	return string(digits[i:])
}

// EncodeRequestBody turns the rule's body into bytes plus a content type.
//
// The conversion is deliberately forgiving in both directions: a JSON document
// asked for as a form is re-encoded as application/x-www-form-urlencoded, and a
// query string asked for as JSON becomes a flat JSON object. That is what makes
// "paste whatever the site sent me" work instead of forcing the operator to
// reshape it by hand.
func EncodeRequestBody(rule storage.KeepaliveRule, now time.Time) ([]byte, string, error) {
	raw := strings.TrimSpace(ExpandTemplate(rule.Body, now))
	if raw == "" {
		return nil, "", nil
	}
	kind := NormalizeBodyType(rule.BodyType)
	if kind == BodyTypeAuto {
		kind = detectBodyType(raw)
	}
	switch kind {
	case BodyTypeJSON:
		body, err := toJSONBody(raw)
		if err != nil {
			return nil, "", err
		}
		return body, "application/json", nil
	case BodyTypeForm:
		body, err := toFormBody(raw)
		if err != nil {
			return nil, "", err
		}
		return body, "application/x-www-form-urlencoded", nil
	default:
		return []byte(raw), "text/plain; charset=utf-8", nil
	}
}

// detectBodyType guesses the shape from the body alone.
func detectBodyType(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if strings.HasPrefix(trimmed, "{") || strings.HasPrefix(trimmed, "[") {
		return BodyTypeJSON
	}
	if looksLikeBase64(trimmed) {
		return BodyTypeRaw
	}
	if looksLikeForm(trimmed) {
		return BodyTypeForm
	}
	return BodyTypeRaw
}

// looksLikeBase64 reports whether the whole token is padded base64, which must
// not be mistaken for a form because it ends with '='.
func looksLikeBase64(s string) bool {
	if len(s) < 4 || len(s)%4 != 0 || !strings.HasSuffix(s, "=") {
		return false
	}
	for _, r := range s {
		switch {
		case r >= 'A' && r <= 'Z', r >= 'a' && r <= 'z', r >= '0' && r <= '9', r == '+', r == '/', r == '=':
		default:
			return false
		}
	}
	return true
}

// looksLikeForm reports whether the text is an a=1&b=2 style form: no
// whitespace, every non-empty segment has a non-empty key before its '='.
func looksLikeForm(trimmed string) bool {
	if trimmed == "" || !strings.Contains(trimmed, "=") || strings.ContainsAny(trimmed, " \n\t\r") {
		return false
	}
	for _, seg := range strings.Split(trimmed, "&") {
		if seg == "" {
			continue
		}
		eq := strings.Index(seg, "=")
		if eq <= 0 {
			return false
		}
	}
	return true
}

// toJSONBody validates JSON, and converts a query string when that is what was
// pasted.
func toJSONBody(raw string) ([]byte, error) {
	var probe any
	if err := json.Unmarshal([]byte(raw), &probe); err == nil {
		compact, err := json.Marshal(probe)
		if err != nil {
			return nil, err
		}
		return compact, nil
	}
	if strings.ContainsAny(raw, "{[") {
		return nil, errors.New("请求体像 JSON 但不合法，请检查引号/逗号/括号")
	}
	if !strings.Contains(raw, "=") {
		return nil, errors.New("请求体不是合法 JSON（也不是 a=1&b=2 表单）")
	}
	values, err := url.ParseQuery(raw)
	if err != nil || len(values) == 0 {
		return nil, errors.New("请求体不是合法 JSON（也无法当作 a=1&b=2 解析）")
	}
	obj := map[string]string{}
	for key, list := range values {
		obj[key] = strings.Join(list, ",")
	}
	encoded, err := json.Marshal(obj)
	if err != nil {
		return nil, err
	}
	return encoded, nil
}

// toFormBody encodes a form, converting a JSON object when that is what was
// pasted.
func toFormBody(raw string) ([]byte, error) {
	trimmed := strings.TrimSpace(raw)
	decoder := json.NewDecoder(strings.NewReader(trimmed))
	decoder.UseNumber()
	var probe map[string]any
	jsonErr := decoder.Decode(&probe)
	if jsonErr == nil {
		// Decode stops at the end of the first value; anything after it means
		// the operator pasted a malformed document, which must not be silently
		// truncated into a form.
		var trailing any
		if extraErr := decoder.Decode(&trailing); extraErr != io.EOF {
			jsonErr = errors.New("JSON 末尾有多余内容")
		}
	}
	if jsonErr == nil {
		if probe == nil {
			return nil, errors.New("JSON 请求体不是对象（null 无法转换为表单）")
		}
		values := url.Values{}
		for key, value := range probe {
			switch v := value.(type) {
			case string:
				values.Set(key, v)
			case bool:
				values.Set(key, map[bool]string{true: "true", false: "false"}[v])
			case nil:
				values.Set(key, "")
			default:
				encoded, err := json.Marshal(v)
				if err != nil {
					return nil, err
				}
				values.Set(key, string(encoded))
			}
		}
		return []byte(values.Encode()), nil
	}
	if strings.HasPrefix(trimmed, "{") || strings.HasPrefix(trimmed, "[") {
		return nil, errors.New("请求体像 JSON 但无法转换为表单对象: " + jsonErr.Error())
	}
	if !strings.Contains(trimmed, "=") {
		return nil, errors.New("请求体不是合法的 a=1&b=2 表单")
	}
	values, err := url.ParseQuery(trimmed)
	if err != nil || len(values) == 0 {
		return nil, errors.New("请求体不是合法的 a=1&b=2 表单")
	}
	return []byte(values.Encode()), nil
}

// bodyPreview shortens a body for logs and error messages without echoing a
// token-sized payload in full.
func bodyPreview(body []byte) string {
	text := strings.TrimSpace(string(body))
	runes := []rune(text)
	if len(runes) > 120 {
		return string(runes[:120]) + "…"
	}
	return text
}

// isProbablyEmptyBody reports whether a body carries no meaningful payload.
func isProbablyEmptyBody(body []byte) bool {
	return len(bytes.TrimSpace(body)) == 0
}
