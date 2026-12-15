package validators

import "testing"

func TestSmartPlayDisablesGenericExternal(t *testing.T) {
	result := ValidateNodeInput(map[string]any{"name": "node", "target": "https://upstream.example", "directPlay": " SMART ", "directExternal": true})
	if result.Error != "" || result.Node.DirectPlay != "smart" || result.Node.DirectExternal {
		t.Fatalf("smart node = %+v", result)
	}
}
