package config

import (
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/caarlos0/env/v11"
)

func TestLoadDefaults(t *testing.T) {
	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load() returned error: %v", err)
	}

	want := Config{
		Port:             9090,
		MetricsPort:      9091,
		CheckURL:         "http://localhost:15672/api/health/checks/ready-to-serve-clients",
		Path:             "/ready-to-serve",
		CheckInterval:    2 * time.Second,
		CheckTimeout:     3 * time.Second,
		StaleAfter:       10 * time.Second,
		LogLevel:         "info",
		FailureThreshold: 1,
	}
	if *cfg != want {
		t.Errorf("Load() = %+v, want %+v", *cfg, want)
	}
}

func TestLoadOverrides(t *testing.T) {
	t.Setenv(EnvPrefix+"PORT", "18080")
	t.Setenv(EnvPrefix+"METRICS_PORT", "18081")
	t.Setenv(EnvPrefix+"CHECK_URL", "https://rabbit.internal:15671/api/health/checks/ready-to-serve-clients")
	t.Setenv(EnvPrefix+"PATH", "/gate")
	t.Setenv(EnvPrefix+"CHECK_INTERVAL", "1s")
	t.Setenv(EnvPrefix+"CHECK_TIMEOUT", "500ms")
	t.Setenv(EnvPrefix+"STALE_AFTER", "10s")
	t.Setenv(EnvPrefix+"LOG_LEVEL", "debug")
	t.Setenv(EnvPrefix+"FAILURE_THRESHOLD", "3")

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load() returned error: %v", err)
	}

	want := Config{
		Port:             18080,
		MetricsPort:      18081,
		CheckURL:         "https://rabbit.internal:15671/api/health/checks/ready-to-serve-clients",
		Path:             "/gate",
		CheckInterval:    time.Second,
		CheckTimeout:     500 * time.Millisecond,
		StaleAfter:       10 * time.Second,
		LogLevel:         "debug",
		FailureThreshold: 3,
	}
	if *cfg != want {
		t.Errorf("Load() = %+v, want %+v", *cfg, want)
	}
	if got := cfg.SlogLevel(); got != slog.LevelDebug {
		t.Errorf("SlogLevel() = %v, want %v", got, slog.LevelDebug)
	}
}

func TestLoadRejectsInvalidValues(t *testing.T) {
	tests := []struct {
		name    string
		env     map[string]string
		wantVar string
	}{
		{"port zero", map[string]string{"PORT": "0"}, "PORT"},
		{"port too large", map[string]string{"PORT": "70000"}, "PORT"},
		{"port not a number", map[string]string{"PORT": "http"}, "PORT"},
		{"metrics port zero", map[string]string{"METRICS_PORT": "0"}, "METRICS_PORT"},
		{"metrics port too large", map[string]string{"METRICS_PORT": "70000"}, "METRICS_PORT"},
		{"metrics port not a number", map[string]string{"METRICS_PORT": "metrics"}, "METRICS_PORT"},
		{"metrics port same as port", map[string]string{"PORT": "9100", "METRICS_PORT": "9100"}, "METRICS_PORT"},
		{"metrics port same as default port", map[string]string{"METRICS_PORT": "9090"}, "METRICS_PORT"},
		{"url without scheme", map[string]string{"CHECK_URL": "localhost:15672/api"}, "CHECK_URL"},
		{"url with wrong scheme", map[string]string{"CHECK_URL": "ftp://localhost/api"}, "CHECK_URL"},
		{"url without host", map[string]string{"CHECK_URL": "http:///api"}, "CHECK_URL"},
		{"path without slash", map[string]string{"PATH": "ready-to-serve"}, "PATH"},
		{"interval not positive", map[string]string{"CHECK_INTERVAL": "0s"}, "CHECK_INTERVAL"},
		{"interval negative", map[string]string{"CHECK_INTERVAL": "-1s"}, "CHECK_INTERVAL"},
		{"interval unparsable", map[string]string{"CHECK_INTERVAL": "soon"}, "CHECK_INTERVAL"},
		{"timeout not positive", map[string]string{"CHECK_TIMEOUT": "0s"}, "CHECK_TIMEOUT"},
		{"stale after not positive", map[string]string{"STALE_AFTER": "0s"}, "STALE_AFTER"},
		{"unknown log level", map[string]string{"LOG_LEVEL": "trace"}, "LOG_LEVEL"},
		{"failure threshold zero", map[string]string{"FAILURE_THRESHOLD": "0"}, "FAILURE_THRESHOLD"},
		{"failure threshold negative", map[string]string{"FAILURE_THRESHOLD": "-1"}, "FAILURE_THRESHOLD"},
		{"failure threshold not a number", map[string]string{"FAILURE_THRESHOLD": "three"}, "FAILURE_THRESHOLD"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			for name, value := range tt.env {
				t.Setenv(EnvPrefix+name, value)
			}

			cfg, err := Load()
			if err == nil {
				t.Fatalf("Load() = %+v, want error", cfg)
			}
			if !strings.Contains(err.Error(), tt.wantVar) {
				t.Errorf("Load() error = %q, want it to name %s", err, tt.wantVar)
			}
		})
	}
}

func TestWarnings(t *testing.T) {
	tests := []struct {
		name     string
		cfg      Config
		wantWarn bool
	}{
		{"stale window covers a slow probe", Config{CheckInterval: 2 * time.Second, CheckTimeout: 3 * time.Second, StaleAfter: 10 * time.Second}, false},
		// The shipped defaults used to sit exactly here, where a slow probe plus
		// timer jitter is enough to make a healthy node look stale.
		{"stale window exactly covers interval plus timeout", Config{CheckInterval: 2 * time.Second, CheckTimeout: 3 * time.Second, StaleAfter: 5 * time.Second}, true},
		{"stale window too short", Config{CheckInterval: 2 * time.Second, CheckTimeout: 3 * time.Second, StaleAfter: 4 * time.Second}, true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			warnings := tt.cfg.Warnings()
			if got := len(warnings) > 0; got != tt.wantWarn {
				t.Fatalf("Warnings() = %v, want warning: %v", warnings, tt.wantWarn)
			}
			if tt.wantWarn && !strings.Contains(warnings[0], "STALE_AFTER") {
				t.Errorf("Warnings() = %q, want it to name STALE_AFTER", warnings[0])
			}
		})
	}
}

func TestLogValueHidesNothingUnexpected(t *testing.T) {
	cfg := Config{Port: 9090, MetricsPort: 9091, CheckURL: "http://localhost:15672/api", Path: "/ready-to-serve", LogLevel: "info"}

	attrs := cfg.LogValue().Group()
	if len(attrs) != 10 {
		t.Fatalf("LogValue() has %d attributes, want 10", len(attrs))
	}
	if got := attrValue(cfg.LogValue(), "metrics_port"); got != int64(9091) {
		t.Errorf("LogValue() metrics_port = %v, want 9091", got)
	}
}

func TestLoadAuthToken(t *testing.T) {
	const token = "0123456789abcdef-token"
	t.Setenv(EnvPrefix+"AUTH_TOKEN", token)

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load() returned error: %v", err)
	}
	if cfg.AuthToken != token {
		t.Errorf("AuthToken = %q, want %q", cfg.AuthToken, token)
	}
}

func TestLoadRejectsUnusableAuthToken(t *testing.T) {
	tests := []struct {
		name  string
		token string
	}{
		{"set but empty", ""},
		{"too short", "short-token"},
		{"contains a space", "0123456789 abcdef-token"},
		{"contains a control character", "0123456789\tabcdef-token"},
		{"not ASCII", "0123456789abcdef-tökén"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv(EnvPrefix+"AUTH_TOKEN", tt.token)

			cfg, err := Load()
			if err == nil {
				t.Fatalf("Load() = %+v, want error", cfg)
			}
			if !strings.Contains(err.Error(), EnvPrefix+"AUTH_TOKEN") {
				t.Errorf("Load() error = %q, want it to name AUTH_TOKEN", err)
			}
			if tt.token != "" && strings.Contains(err.Error(), tt.token) {
				t.Errorf("Load() error = %q, want it not to quote the token", err)
			}
		})
	}
}

func TestLogValueNeverRevealsTheToken(t *testing.T) {
	const token = "0123456789abcdef-token"
	cfg := Config{AuthToken: token}

	for _, attr := range cfg.LogValue().Group() {
		if strings.Contains(attr.Value.String(), token) {
			t.Errorf("LogValue() attribute %s = %q, want the token kept out of the log", attr.Key, attr.Value)
		}
	}
	if got := attrValue(cfg.LogValue(), "auth_token_set"); got != true {
		t.Errorf("auth_token_set = %v, want true", got)
	}
}

func attrValue(group slog.Value, key string) any {
	for _, attr := range group.Group() {
		if attr.Key == key {
			return attr.Value.Any()
		}
	}
	return nil
}

func TestSlogLevel(t *testing.T) {
	tests := []struct {
		level string
		want  slog.Level
	}{
		{"debug", slog.LevelDebug},
		{"info", slog.LevelInfo},
		{"warn", slog.LevelWarn},
		{"error", slog.LevelError},
		{"INFO", slog.LevelInfo},
		{"nonsense", slog.LevelInfo}, // unreachable through Load, which rejects it
	}

	for _, tt := range tests {
		t.Run(tt.level, func(t *testing.T) {
			cfg := Config{LogLevel: tt.level}
			if got := cfg.SlogLevel(); got != tt.want {
				t.Errorf("SlogLevel() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestLoadRejectsUnparsableURL(t *testing.T) {
	t.Setenv(EnvPrefix+"CHECK_URL", "http://[::1/api")

	cfg, err := Load()
	if err == nil {
		t.Fatalf("Load() = %+v, want error", cfg)
	}
	if !strings.Contains(err.Error(), "CHECK_URL") {
		t.Errorf("Load() error = %q, want it to name CHECK_URL", err)
	}
}

func TestWithEnvNames(t *testing.T) {
	t.Run("parse errors name the variable", func(t *testing.T) {
		aggregate := env.AggregateError{Errors: []error{
			env.ParseError{Name: "CheckInterval", Err: errors.New("invalid duration")},
		}}

		got := withEnvNames(aggregate).Error()
		if !strings.Contains(got, EnvPrefix+"CHECK_INTERVAL") {
			t.Errorf("withEnvNames() = %q, want it to name %sCHECK_INTERVAL", got, EnvPrefix)
		}
		if strings.Contains(got, "CheckInterval") {
			t.Errorf("withEnvNames() = %q, want the Go field name replaced", got)
		}
	})

	t.Run("other aggregated errors are kept verbatim", func(t *testing.T) {
		aggregate := env.AggregateError{Errors: []error{errors.New("something else")}}

		if got := withEnvNames(aggregate).Error(); got != "something else" {
			t.Errorf("withEnvNames() = %q, want %q", got, "something else")
		}
	})

	t.Run("unrelated errors pass through", func(t *testing.T) {
		original := errors.New("not from the env library")

		if got := withEnvNames(original); !errors.Is(got, original) {
			t.Errorf("withEnvNames() = %v, want the original error", got)
		}
	})
}

func TestEnvNameFallsBackToTheFieldName(t *testing.T) {
	if got := envName("NoSuchField"); got != "NoSuchField" {
		t.Errorf("envName() = %q, want the field name unchanged", got)
	}
}

func TestLogValueRendersDurationsReadably(t *testing.T) {
	cfg := Config{
		CheckInterval: 2 * time.Second,
		CheckTimeout:  3 * time.Second,
		StaleAfter:    5 * time.Second,
	}

	want := map[string]string{"check_interval": "2s", "check_timeout": "3s", "stale_after": "5s"}
	for _, attr := range cfg.LogValue().Group() {
		expected, ok := want[attr.Key]
		if !ok {
			continue
		}
		if got := attr.Value.String(); got != expected {
			t.Errorf("%s = %q, want %q", attr.Key, got, expected)
		}
		delete(want, attr.Key)
	}
	if len(want) != 0 {
		t.Errorf("LogValue() is missing attributes: %v", want)
	}
}
