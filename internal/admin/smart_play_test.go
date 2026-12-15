package admin

import "testing"

func TestSmartPlayDefault(t *testing.T) {
	if mode, problem := normalizeDirectPlayMode(" SMART ", "auto"); problem != "" || mode != "smart" {
		t.Fatalf("smart default: mode=%s problem=%s", mode, problem)
	}
}
