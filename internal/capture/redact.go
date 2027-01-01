package capture

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/url"
	"regexp"
	"strings"
)

var (
	captureKVSecretRE  = regexp.MustCompile(`(?i)(^|[&?\s"'{(,;])([a-z0-9_\-]*(?:token|password|passwd|secret|api_?key|authorization|cookie)[a-z0-9_\-]*)(["']?\s*[:=]\s*["']?)([^&"'\s,;}<]+)`)
	captureXMLSecretRE = regexp.MustCompile(`(?is)(<(?:password|passwd|pw|token|accesstoken|refreshtoken|authorization|secret|apikey|api_key|cookie)[^>]*>)([^<]*)(</[^>]+>)`)
)

func normalizeSecretKey(key string) string {
	key = strings.ToLower(strings.TrimSpace(key))
	replacer := strings.NewReplacer("_", "", "-", "", ".", "")
	return replacer.Replace(key)
}

func isSensitiveCaptureKey(key string) bool {
	k := normalizeSecretKey(key)
	if k == "" {
		return false
	}
	switch k {
	case "authorization", "proxyauthorization", "cookie", "setcookie", "xadmintoken",
		"xapikey", "apikey", "pw", "pass", "password", "passwd", "secret",
		"keepalivepass", "passphrase",
		"xembyauthorization", "xmediabrowserauthorization", "xembytoken", "xmediabrowsertoken",
		"accesstoken", "refreshtoken", "idtoken", "sessiontoken", "authtoken":
		return true
	}
	return strings.Contains(k, "token") || strings.Contains(k, "password") || strings.Contains(k, "secret")
}

func redactCaptureValue(value any) (any, bool) {
	switch v := value.(type) {
	case map[string]any:
		out := make(map[string]any, len(v))
		changed := false
		for key, item := range v {
			if isSensitiveCaptureKey(key) {
				out[key] = "[redacted]"
				changed = true
				continue
			}
			redacted, itemChanged := redactCaptureValue(item)
			out[key] = redacted
			changed = changed || itemChanged
		}
		return out, changed
	case []any:
		out := make([]any, len(v))
		changed := false
		for i, item := range v {
			redacted, itemChanged := redactCaptureValue(item)
			out[i] = redacted
			changed = changed || itemChanged
		}
		return out, changed
	case []string:
		out := make([]string, len(v))
		changed := false
		for i, item := range v {
			out[i] = redactURLString(item)
			changed = changed || out[i] != item
		}
		return out, changed
	case http.Header:
		out := make(map[string]any, len(v))
		changed := false
		for key, values := range v {
			if isSensitiveCaptureKey(key) {
				out[key] = []string{"[redacted]"}
				changed = true
				continue
			}
			clean := make([]string, len(values))
			for i, item := range values {
				clean[i] = redactURLString(item)
				if clean[i] != item {
					changed = true
				}
			}
			out[key] = clean
		}
		return out, changed
	case map[string]string:
		out := make(map[string]string, len(v))
		changed := false
		for key, item := range v {
			if isSensitiveCaptureKey(key) {
				out[key] = "[redacted]"
				changed = true
				continue
			}
			clean := redactURLString(item)
			out[key] = clean
			if clean != item {
				changed = true
			}
		}
		return out, changed
	case string:
		redacted := redactURLString(v)
		return redacted, redacted != v
	default:
		return value, false
	}
}

func redactCaptureText(text, contentType string) string {
	trimmed := strings.TrimSpace(text)
	base := contentTypeBase(contentType)
	if trimmed != "" && (strings.HasPrefix(trimmed, "{") || strings.HasPrefix(trimmed, "[")) {
		dec := json.NewDecoder(bytes.NewReader([]byte(trimmed)))
		dec.UseNumber()
		var value any
		if err := dec.Decode(&value); err == nil {
			if redacted, changed := redactCaptureValue(value); changed {
				if encoded, err := json.Marshal(redacted); err == nil {
					return string(encoded)
				}
			}
			return text
		}
	}
	if base == "application/x-www-form-urlencoded" || (strings.Contains(text, "=") && strings.Contains(text, "&")) {
		if values, err := url.ParseQuery(strings.TrimSpace(text)); err == nil {
			changed := false
			for key := range values {
				if isSensitiveCaptureKey(key) {
					values[key] = []string{"[redacted]"}
					changed = true
				}
			}
			if changed {
				return values.Encode()
			}
			return text
		}
	}
	if strings.Contains(strings.ToLower(base), "xml") || strings.Contains(trimmed, "<") {
		redacted := captureXMLSecretRE.ReplaceAllString(text, `${1}[redacted]${3}`)
		redacted = captureKVSecretRE.ReplaceAllString(redacted, `${1}${2}${3}[redacted]`)
		return redacted
	}
	return captureKVSecretRE.ReplaceAllString(text, `${1}${2}${3}[redacted]`)
}

func isSensitiveQueryKey(key string) bool {
	k := normalizeSecretKey(key)
	switch k {
	case "apikey", "xembytoken", "xmediabrowsertoken", "token", "accesstoken", "authorization",
		"xembyauthorization", "xmediabrowserauthorization", "password", "pw", "secret":
		return true
	}
	return strings.Contains(k, "token") || strings.Contains(k, "password") || strings.Contains(k, "secret")
}

func redactURLString(raw string) string {
	if raw == "" {
		return raw
	}
	if u, err := url.Parse(raw); err == nil && (u.Scheme != "" || strings.HasPrefix(raw, "/")) {
		if u.RawQuery != "" {
			q := u.Query()
			changed := false
			for key := range q {
				if isSensitiveQueryKey(key) {
					q[key] = []string{"[redacted]"}
					changed = true
				}
			}
			if changed {
				u.RawQuery = q.Encode()
			}
		}
		return u.String()
	}
	return captureKVSecretRE.ReplaceAllString(raw, `${1}${2}${3}[redacted]`)
}

func sanitizeCaptureValue(value any) any {
	redacted, _ := redactCaptureValue(value)
	return redacted
}
