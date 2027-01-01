package config

import "testing"

func TestLoadRejectsInvalidPortAndEmptyDBPathFallsBack(t *testing.T) {
	t.Chdir(t.TempDir())
	t.Setenv("PORT", "70000")
	if _, err := Load(); err == nil {
		t.Fatal("Load() accepted out-of-range PORT")
	}
	t.Setenv("PORT", "not-a-port")
	if _, err := Load(); err == nil {
		t.Fatal("Load() accepted non-numeric PORT")
	}
	t.Setenv("PORT", "8788")
	t.Setenv("DB_PATH", "   ")
	cfg, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Port != 8788 || cfg.DBPath == "" {
		t.Fatalf("cfg = %+v, want explicit port and default DB path", cfg)
	}
}

func TestLoadServerName(t *testing.T) {
	t.Chdir(t.TempDir())
	for _, tt := range []struct {
		name, value, want string
	}{
		{name: "explicit name", value: " hk1 ", want: "hk1"},
		{name: "unset", value: "", want: ""},
		{name: "blank", value: "  ", want: ""},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv("SERVER_NAME", tt.value)
			cfg, err := Load()
			if err != nil {
				t.Fatal(err)
			}
			if cfg.ServerName != tt.want {
				t.Fatalf("ServerName = %q, want %q", cfg.ServerName, tt.want)
			}
		})
	}
}

func TestEnvBoolParsesAdmin2FADisabledValues(t *testing.T) {
	for _, tt := range []struct {
		value string
		want  bool
	}{
		{value: "true", want: true},
		{value: "1", want: true},
		{value: "on", want: true},
		{value: "false", want: false},
		{value: "0", want: false},
		{value: "", want: false},
	} {
		t.Run(tt.value, func(t *testing.T) {
			t.Setenv("ADMIN_2FA_DISABLED", tt.value)
			if got := envBool("ADMIN_2FA_DISABLED", false); got != tt.want {
				t.Fatalf("envBool() = %v, want %v", got, tt.want)
			}
		})
	}
}
