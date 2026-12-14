package validators

import (
	"testing"
)

// The keepalive editor lets a rule say "every N days, inside this time window".
// These cases lock the wire format so the panel cannot save something the
// scheduler would interpret differently (or silently widen to a 24h run).
func TestValidateKeepaliveRulesWindow(t *testing.T) {
	cases := []struct {
		name      string
		rule      map[string]any
		wantAt    string
		wantUntil string
		wantErr   bool
	}{
		{
			name:      "start only means effective from that time on",
			rule:      map[string]any{"kind": "login", "at": "08:30", "until": ""},
			wantAt:    "08:30",
			wantUntil: "",
		},
		{
			name:      "window is kept as given",
			rule:      map[string]any{"kind": "play", "at": "03:00", "until": "03:10", "playSeconds": 120},
			wantAt:    "03:00",
			wantUntil: "03:10",
		},
		{
			name:      "cross midnight window survives",
			rule:      map[string]any{"kind": "checkin", "at": "23:50", "until": "00:20", "url": "https://e.example.com/checkin"},
			wantAt:    "23:50",
			wantUntil: "00:20",
		},
		{
			name:      "until equal to at collapses to no window",
			rule:      map[string]any{"kind": "login", "at": "08:30", "until": "08:30"},
			wantAt:    "08:30",
			wantUntil: "",
		},
		{
			name:    "bad until is rejected",
			rule:    map[string]any{"kind": "login", "at": "08:30", "until": "99:99"},
			wantErr: true,
		},
		{
			name:    "bad at is rejected",
			rule:    map[string]any{"kind": "login", "at": "half past"},
			wantErr: true,
		},
		{
			name:    "interval beyond a year is rejected",
			rule:    map[string]any{"kind": "login", "at": "08:30", "everyDays": 366},
			wantErr: true,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rules, errText := validateKeepaliveRules([]any{tc.rule})
			if tc.wantErr {
				if errText == "" {
					t.Fatalf("want error, got rules %+v", rules)
				}
				return
			}
			if errText != "" {
				t.Fatalf("unexpected error: %s", errText)
			}
			if len(rules) != 1 {
				t.Fatalf("rules = %d, want 1", len(rules))
			}
			if rules[0].At != tc.wantAt {
				t.Fatalf("At = %q, want %q", rules[0].At, tc.wantAt)
			}
			if rules[0].Until != tc.wantUntil {
				t.Fatalf("Until = %q, want %q", rules[0].Until, tc.wantUntil)
			}
		})
	}
}

// A checkin rule may use any method the panel offers; anything else must be
// refused instead of being sent as a body-less GET.
func TestValidateKeepaliveRulesCheckinMethod(t *testing.T) {
	for _, method := range []string{"GET", "POST", "PUT", "PATCH", "DELETE", "HEAD"} {
		want := map[string]any{"kind": "checkin", "url": "https://e.example.com/checkin", "method": method}
		rules, errText := validateKeepaliveRules([]any{want})
		if errText != "" {
			t.Fatalf("%s: unexpected error %s", method, errText)
		}
		if rules[0].Method != method {
			t.Fatalf("Method = %q, want %q", rules[0].Method, method)
		}
	}
	if _, errText := validateKeepaliveRules([]any{map[string]any{"kind": "checkin", "url": "https://e.example.com/checkin", "method": "TRACE"}}); errText == "" {
		t.Fatal("TRACE should be refused")
	}
}

// Missing ids get a stable position-based one so the scheduler key survives a
// round trip through the panel.
func TestValidateKeepaliveRulesAssignsIDs(t *testing.T) {
	rules, errText := validateKeepaliveRules([]any{
		map[string]any{"kind": "login", "at": "08:30"},
		map[string]any{"kind": "login", "at": "09:30"},
	})
	if errText != "" {
		t.Fatalf("unexpected error: %s", errText)
	}
	if rules[0].ID != "r1" || rules[1].ID != "r2" {
		t.Fatalf("ids = %q, %q, want r1, r2", rules[0].ID, rules[1].ID)
	}
}

// The panel now separates "pure interval", "once a day at a clock time" and
// "interval inside a daily window". These cases lock that wire format: an old
// rule without a mode must keep the window meaning, and a daily rule must not
// keep a stale window that would make the scheduler skip it.
func TestValidateKeepaliveRulesMode(t *testing.T) {
	cases := []struct {
		name      string
		rule      map[string]any
		wantMode  string
		wantDays  int
		wantHours int
		wantUntil string
		wantErr   bool
	}{
		{
			name:      "omitted mode stays window for legacy rules",
			rule:      map[string]any{"kind": "login", "at": "08:30", "everyDays": 2},
			wantMode:  "window",
			wantDays:  2,
			wantHours: 0,
		},
		{
			name:      "interval keeps days and hours",
			rule:      map[string]any{"kind": "login", "mode": "interval", "everyDays": 1, "everyHours": 6},
			wantMode:  "interval",
			wantDays:  1,
			wantHours: 6,
		},
		{
			name:      "sub-day interval keeps zero days",
			rule:      map[string]any{"kind": "play", "mode": "interval", "everyDays": 0, "everyHours": 3, "playSeconds": 60},
			wantMode:  "interval",
			wantDays:  0,
			wantHours: 3,
		},
		{
			name:      "daily drops the window",
			rule:      map[string]any{"kind": "login", "mode": "daily", "at": "07:15", "until": "09:00"},
			wantMode:  "daily",
			wantDays:  0,
			wantHours: 0,
			wantUntil: "",
		},
		{
			name:     "zero interval falls back to one day",
			rule:     map[string]any{"kind": "login", "mode": "interval", "everyDays": 0, "everyHours": 0},
			wantMode: "interval",
			wantDays: 1,
		},
		{
			name:    "unknown mode is rejected",
			rule:    map[string]any{"kind": "login", "mode": "cron"},
			wantErr: true,
		},
		{
			name:    "hours beyond a day are rejected",
			rule:    map[string]any{"kind": "login", "mode": "interval", "everyHours": 24},
			wantErr: true,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rules, errText := validateKeepaliveRules([]any{tc.rule})
			if tc.wantErr {
				if errText == "" {
					t.Fatalf("want error, got rules %+v", rules)
				}
				return
			}
			if errText != "" {
				t.Fatalf("unexpected error: %s", errText)
			}
			got := rules[0]
			if got.Mode != tc.wantMode {
				t.Fatalf("Mode = %q, want %q", got.Mode, tc.wantMode)
			}
			if got.EveryDays != tc.wantDays {
				t.Fatalf("EveryDays = %d, want %d", got.EveryDays, tc.wantDays)
			}
			if got.EveryHours != tc.wantHours {
				t.Fatalf("EveryHours = %d, want %d", got.EveryHours, tc.wantHours)
			}
			if got.Until != tc.wantUntil {
				t.Fatalf("Until = %q, want %q", got.Until, tc.wantUntil)
			}
		})
	}
}

// The check-in payload is what the sites that only "keep alive" through a POST
// actually grade, so the editor round-trip has to preserve body, encoding and
// headers verbatim and reject an encoding it cannot send.
func TestValidateKeepaliveRuleBody(t *testing.T) {
	rules, errText := validateKeepaliveRules([]any{map[string]any{
		"kind":     "checkin",
		"url":      "https://site.example/checkin",
		"method":   "post",
		"body":     `{"sign":"{{ms}}","uid":7}`,
		"bodyType": "application/json",
		"headers":  "X-Token: abc\nReferer: https://site.example/",
	}})
	if errText != "" {
		t.Fatalf("unexpected error: %s", errText)
	}
	got := rules[0]
	if got.Method != "POST" {
		t.Fatalf("Method = %q, want POST", got.Method)
	}
	if got.Body != `{"sign":"{{ms}}","uid":7}` {
		t.Fatalf("Body = %q", got.Body)
	}
	if got.BodyType != "json" {
		t.Fatalf("BodyType = %q, want json", got.BodyType)
	}
	if got.Headers != "X-Token: abc\nReferer: https://site.example/" {
		t.Fatalf("Headers = %q", got.Headers)
	}
	if !got.VerifyPlayback() {
		t.Fatal("verify must default to on when the rule does not set it")
	}
	if _, errText := validateKeepaliveRules([]any{map[string]any{
		"kind": "checkin", "url": "https://site.example/checkin", "method": "POST",
		"body": "a=1", "bodyType": "xml",
	}}); errText == "" {
		t.Fatal("an unknown body type must be rejected")
	}
	if _, errText := validateKeepaliveRules([]any{map[string]any{
		"kind": "checkin", "url": "https://site.example/checkin", "method": "POST",
		"headers": "no colon here",
	}}); errText == "" {
		t.Fatal("a malformed header line must be rejected")
	}
}
