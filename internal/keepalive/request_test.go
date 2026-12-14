package keepalive

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"embyproxy/internal/storage"
)

// storageRule builds a check-in rule carrying just the request-shape fields.
func storageRule(bodyType, body, headers string) storage.KeepaliveRule {
	return storage.KeepaliveRule{
		ID:       "r-body",
		Kind:     storage.KeepaliveKindCheckin,
		Enabled:  true,
		Body:     body,
		BodyType: bodyType,
		Headers:  headers,
	}
}

// The check-in form is where a 签到 site either accepts the request or answers
// 400 because the body was missing: EncodeRequestBody has to guess right on the
// common shapes and never mangle a body the operator wrote by hand.
func TestEncodeRequestBodyDetectsShape(t *testing.T) {
	now := time.Date(2026, 6, 8, 9, 30, 0, 0, time.UTC)
	cases := []struct {
		name        string
		body        string
		bodyType    string
		wantBody    string
		wantType    string
		wantNoBody  bool
		wantErr     bool
		wantContain string
	}{
		{name: "empty", body: "", bodyType: "auto", wantNoBody: true},
		{name: "json", body: `{"a":1}`, bodyType: "auto", wantBody: `{"a":1}`, wantType: "application/json"},
		{name: "json is compacted", body: `  {"a": 1}  `, bodyType: "auto", wantBody: `{"a":1}`, wantType: "application/json"},
		{name: "form", body: "a=1&b=2", bodyType: "auto", wantBody: "a=1&b=2", wantType: "application/x-www-form-urlencoded"},
		{name: "form with trailing newline", body: "a=1&b=2\n", bodyType: "auto", wantBody: "a=1&b=2", wantType: "application/x-www-form-urlencoded"},
		{name: "form is re-encoded and sorted", body: "b=2&a=1", bodyType: "form", wantBody: "a=1&b=2", wantType: "application/x-www-form-urlencoded"},
		{name: "json forced as form becomes form", body: `{"a":"1","b":2}`, bodyType: "form", wantBody: "a=1&b=2", wantType: "application/x-www-form-urlencoded"},
		{name: "form forced as json becomes json", body: "a=1", bodyType: "json", wantContain: `"a":"1"`, wantType: "application/json"},
		{name: "raw is trimmed but not reshaped", body: "  hello  ", bodyType: "raw", wantBody: "hello", wantType: "text/plain; charset=utf-8"},
		{name: "spaces make it raw text", body: "hello world", bodyType: "auto", wantBody: "hello world", wantType: "text/plain; charset=utf-8"},
		{name: "broken json is reported", body: `{"a":`, bodyType: "auto", wantErr: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			payload, contentType, err := EncodeRequestBody(storageRule(tc.bodyType, tc.body, ""), now)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("err = nil, payload = %q", payload)
				}
				return
			}
			if err != nil {
				t.Fatalf("EncodeRequestBody: %v", err)
			}
			if tc.wantNoBody {
				if len(payload) != 0 || contentType != "" {
					t.Fatalf("payload = %q, contentType = %q, want empty", payload, contentType)
				}
				return
			}
			if tc.wantContain != "" {
				if !strings.Contains(string(payload), tc.wantContain) {
					t.Fatalf("payload = %q, want to contain %q", payload, tc.wantContain)
				}
			} else if string(payload) != tc.wantBody {
				t.Fatalf("payload = %q, want %q", payload, tc.wantBody)
			}
			if contentType != tc.wantType {
				t.Fatalf("contentType = %q, want %q", contentType, tc.wantType)
			}
		})
	}
}

// A JSON body that carries a template placeholder must survive marshal round-trip:
// this is the shape a signed check-in API needs (fresh ts + nonce).
func TestEncodeRequestBodyExpandsTemplates(t *testing.T) {
	now := time.Date(2026, 6, 8, 9, 30, 0, 0, time.UTC)
	rule := storageRule("json", `{"ts":"{{date}}","ms":{{ms}},"nonce":"{{uuid}}"}`, "")
	payload, _, err := EncodeRequestBody(rule, now)
	if err != nil {
		t.Fatalf("EncodeRequestBody: %v", err)
	}
	var decoded map[string]any
	if err := json.Unmarshal(payload, &decoded); err != nil {
		t.Fatalf("payload is not valid JSON after expansion: %v (%s)", err, payload)
	}
	if decoded["ts"] != "2026-06-08" {
		t.Fatalf("ts = %v", decoded["ts"])
	}
	if decoded["ms"] != float64(now.UnixMilli()) {
		t.Fatalf("ms = %v, want %d", decoded["ms"], now.UnixMilli())
	}
	if nonce, _ := decoded["nonce"].(string); len(nonce) != 32 {
		t.Fatalf("nonce = %q, want 32 hex chars", nonce)
	}
}

func TestExpandTemplateUnknownPlaceholderIsKept(t *testing.T) {
	now := time.Date(2026, 6, 8, 9, 30, 0, 0, time.UTC)
	got := ExpandTemplate("/sign?d={{date}}&x={{ nope }}", now)
	if got != "/sign?d=2026-06-08&x={{ nope }}" {
		t.Fatalf("got = %q", got)
	}
}

// parseHeaderLines is what turns the textarea into headers; it must accept the
// shapes people actually paste (colon, equals, comments, quoted cURL values).
func TestParseHeaderLines(t *testing.T) {
	raw := "# 说明\nUser-Agent: Mozilla/5.0\nReferer=https://example.com/\nX-A: \"quoted\"\r\n\r\n  X-B :  two spaces  \nX-C:\ninvalid-line\n"
	got := parseHeaderLines(raw)
	want := map[string]string{
		"User-Agent": "Mozilla/5.0",
		"Referer":    "https://example.com/",
		"X-A":        "quoted",
		"X-B":        "two spaces",
		"X-C":        "",
	}
	if len(got) != len(want) {
		t.Fatalf("headers = %#v, want %d entries", got, len(want))
	}
	for k, v := range want {
		if got[k] != v {
			t.Fatalf("header %s = %q, want %q", k, got[k], v)
		}
	}
	if names := headerNames(got); strings.Join(names, ",") != "Referer,User-Agent,X-A,X-B,X-C" {
		t.Fatalf("headerNames = %v", names)
	}
}

// Regression: a padded base64 token ends with '=' and must stay raw text, not
// be mistaken for a form. A JSON number converted to a form must keep every
// digit (float64 would round it). A non-form string with no '=' is rejected
// instead of being silently turned into {"key":""}.
func TestEncodeRequestBodyEdgeCases(t *testing.T) {
	now := time.Date(2026, 6, 8, 9, 30, 0, 0, time.UTC)
	cases := []struct {
		name     string
		body     string
		bodyType string
		wantBody string
		wantType string
		wantErr  bool
	}{
		{name: "padded base64 stays raw", body: "YWJjZA==", bodyType: "auto", wantBody: "YWJjZA==", wantType: "text/plain; charset=utf-8"},
		{name: "signed token stays raw", body: "abc=", bodyType: "auto", wantBody: "abc=", wantType: "text/plain; charset=utf-8"},
		{name: "form value with padding is still form", body: "token=YWJjZA==", bodyType: "auto", wantBody: "token=YWJjZA%3D%3D", wantType: "application/x-www-form-urlencoded"},
		{name: "json big number as form keeps digits", body: `{"id":1234567890123456789}`, bodyType: "form", wantBody: "id=1234567890123456789", wantType: "application/x-www-form-urlencoded"},
		{name: "json array cannot become form", body: `[1,2]`, bodyType: "form", wantErr: true},
		{name: "bare text cannot become json", body: "hello", bodyType: "json", wantErr: true},
		{name: "bare text cannot become form", body: "hello", bodyType: "form", wantErr: true},
		{name: "json null cannot become form", body: "null", bodyType: "form", wantErr: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			payload, contentType, err := EncodeRequestBody(storageRule(tc.bodyType, tc.body, ""), now)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("err = nil, payload = %q", payload)
				}
				return
			}
			if err != nil {
				t.Fatalf("EncodeRequestBody: %v", err)
			}
			if string(payload) != tc.wantBody || contentType != tc.wantType {
				t.Fatalf("got (%q, %q), want (%q, %q)", payload, contentType, tc.wantBody, tc.wantType)
			}
		})
	}
}

// Regression: header names are canonicalised so "x-token" and "X-Token" are one
// header (last wins), invalid names are dropped, and only one matching layer of
// quotes is stripped.
func TestParseHeaderLinesCanonicalisesAndValidates(t *testing.T) {
	raw := "x-token: first\nX-Token: second\nBad Name: x\n\"quoted\": v\nX-Q: \"inner\"\n"
	got := parseHeaderLines(raw)
	if got["X-Token"] != "second" {
		t.Fatalf("X-Token = %q, want second", got["X-Token"])
	}
	if _, ok := got["x-token"]; ok {
		t.Fatalf("duplicate lowercase key survived: %#v", got)
	}
	if _, ok := got["Bad Name"]; ok {
		t.Fatalf("invalid header name accepted: %#v", got)
	}
	if got["X-Q"] != "inner" {
		t.Fatalf("X-Q = %q, want inner", got["X-Q"])
	}
}

func TestNormalizeBodyTypeAliases(t *testing.T) {
	cases := map[string]string{
		"":                                  BodyTypeAuto,
		"JSON":                              BodyTypeJSON,
		"application/json":                  BodyTypeJSON,
		"form-urlencoded":                   BodyTypeForm,
		"application/x-www-form-urlencoded": BodyTypeForm,
		"text":                              BodyTypeRaw,
		"whatever":                          BodyTypeAuto,
	}
	for input, want := range cases {
		if got := NormalizeBodyType(input); got != want {
			t.Fatalf("NormalizeBodyType(%q) = %q, want %q", input, got, want)
		}
	}
}
