package capture

import (
	"net/http"
	"strings"
	"testing"
)

func TestCaptureRedactionRemovesCredentials(t *testing.T) {
	jsonText := `{"Username":"alice","Pw":"super-secret-pw","AccessToken":"tok-123","nested":{"Cookie":"sid=abc","keepalivePass":"kp-456"},"safe":"hello"}`
	got := redactCaptureText(jsonText, "application/json")
	for _, secret := range []string{"super-secret-pw", "tok-123", "sid=abc", "kp-456"} {
		if strings.Contains(got, secret) {
			t.Fatalf("redacted JSON still contains %q: %s", secret, got)
		}
	}
	if !strings.Contains(got, `"safe":"hello"`) {
		t.Fatalf("redaction removed non-sensitive data: %s", got)
	}
	form := redactCaptureText("username=alice&password=pw-secret&api_key=key-secret&foo=bar", "application/x-www-form-urlencoded")
	if strings.Contains(form, "pw-secret") || strings.Contains(form, "key-secret") || !strings.Contains(form, "foo=bar") {
		t.Fatalf("form redaction = %q", form)
	}
	xml := redactCaptureText(`<login><user>alice</user><Password>xml-secret</Password><token>xml-token</token></login>`, "application/xml")
	if strings.Contains(xml, "xml-secret") || strings.Contains(xml, "xml-token") {
		t.Fatalf("XML redaction = %q", xml)
	}
}

func TestCaptureRedactionHeadersAndURL(t *testing.T) {
	headers := http.Header{
		"Cookie":         {"ep_admin_session=sess-secret"},
		"X-Admin-Token":  {"admin-secret"},
		"Authorization":  {"Bearer bearer-secret"},
		"X-Emby-Token":   {"emby-secret"},
		"X-Emby-User-Id": {"user-1"},
	}
	out := headersToMap(headers)
	joined := ""
	for key, value := range out {
		joined += key + "=" + value.(string) + ";"
	}
	for _, secret := range []string{"sess-secret", "admin-secret", "bearer-secret", "emby-secret"} {
		if strings.Contains(joined, secret) {
			t.Fatalf("headersToMap leaked %q: %v", secret, out)
		}
	}
	if out["x-emby-user-id"] != "user-1" {
		t.Fatalf("non-sensitive header changed: %v", out)
	}
	urlOut := redactURLString("/node/node-secret/emby/Users/AuthenticateByName?X-Emby-Token=query-secret&foo=bar")
	if strings.Contains(urlOut, "query-secret") || !strings.Contains(urlOut, "foo=bar") {
		t.Fatalf("URL redaction = %q", urlOut)
	}
}
