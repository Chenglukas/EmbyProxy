package admin

import (
	"testing"

	"embyproxy/internal/config"
	"embyproxy/internal/storage"
)

func systemConfigFrom(t *testing.T, result map[string]any) storage.SystemConfig {
	t.Helper()
	cfg, ok := result["config"].(storage.SystemConfig)
	if !ok {
		t.Fatalf("config.get returned %T, want storage.SystemConfig", result["config"])
	}
	return cfg
}

func TestConfigSetPersistsCacheAndDirectPlayFields(t *testing.T) {
	h := newAuthTestHandler(t, config.Config{AdminToken: "config-cache-test-token"})

	mustDispatch(t, h, "config.set", map[string]any{"config": map[string]any{
		"imageCacheEnabled":       true,
		"imageCacheTtlDays":       7,
		"imageCacheMaxMb":         512,
		"imageCacheClientTtlDays": 30,
		"imageCacheUnifyVariants": false,
		"imageCacheRequireToken":  true,
		"directPlayMode":          "redirect",
		"directPlaySignedUrl":     true,
		"spliceMinBodyKB":         1024,
	}})

	cfg := systemConfigFrom(t, mustDispatch(t, h, "config.get", nil))
	if !cfg.ImageCacheEnabled || cfg.ImageCacheTTLDays != 7 {
		t.Fatalf("image cache basics = enabled:%v ttl:%d", cfg.ImageCacheEnabled, cfg.ImageCacheTTLDays)
	}
	if cfg.ImageCacheMaxMB != 512 {
		t.Fatalf("imageCacheMaxMb = %d, want 512", cfg.ImageCacheMaxMB)
	}
	if cfg.ImageCacheClientTTLDays != 30 {
		t.Fatalf("imageCacheClientTtlDays = %d, want 30", cfg.ImageCacheClientTTLDays)
	}
	if cfg.ImageCacheUnifyVariants {
		t.Fatal("imageCacheUnifyVariants was set to false but reads back true")
	}
	if !cfg.ImageCacheRequireToken {
		t.Fatal("imageCacheRequireToken was set to true but reads back false")
	}
	if !cfg.DirectPlaySignedURL {
		t.Fatal("directPlaySignedUrl was set to true but reads back false")
	}
	if cfg.SpliceMinBodyKB != 1024 {
		t.Fatalf("spliceMinBodyKB = %d, want 1024", cfg.SpliceMinBodyKB)
	}
}

func TestConfigSetClampsCacheCapAndSpliceThreshold(t *testing.T) {
	h := newAuthTestHandler(t, config.Config{AdminToken: "config-clamp-test-token"})

	mustDispatch(t, h, "config.set", map[string]any{"config": map[string]any{
		"imageCacheMaxMb": 1,
		"spliceMinBodyKB": 0,
	}})
	cfg := systemConfigFrom(t, mustDispatch(t, h, "config.get", nil))
	if cfg.ImageCacheMaxMB != 64 {
		t.Fatalf("imageCacheMaxMb = %d, want the 64 MB floor", cfg.ImageCacheMaxMB)
	}
	if cfg.SpliceMinBodyKB != 0 {
		t.Fatalf("spliceMinBodyKB = %d, want 0 (threshold disabled)", cfg.SpliceMinBodyKB)
	}
}

func TestConfigGetRuntimeReportsDirectPlayRedirects(t *testing.T) {
	h := newAuthTestHandler(t, config.Config{AdminToken: "config-runtime-test-token"})
	result := mustDispatch(t, h, "config.get", nil)
	runtime, ok := result["runtime"].(map[string]any)
	if !ok {
		t.Fatalf("runtime = %T, want map", result["runtime"])
	}
	if _, ok := runtime["directPlayRedirects"]; !ok {
		t.Fatal("runtime report is missing directPlayRedirects")
	}
}
