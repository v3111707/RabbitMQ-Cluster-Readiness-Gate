// Package config loads and validates the sidecar configuration from the
// environment.
package config

import (
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"os"
	"reflect"
	"strings"
	"time"

	"github.com/caarlos0/env/v11"
)

// EnvPrefix is the common prefix of every sidecar environment variable.
const EnvPrefix = "RMQ_GATE_"

// minAuthTokenLength is the shortest accepted AUTH_TOKEN.
const minAuthTokenLength = 16

// Config is the effective sidecar configuration.
type Config struct {
	Port             int           `env:"PORT"              envDefault:"9090"`
	MetricsPort      int           `env:"METRICS_PORT"      envDefault:"9091"`
	CheckURL         string        `env:"CHECK_URL"         envDefault:"http://localhost:15672/api/health/checks/ready-to-serve-clients"`
	Path             string        `env:"PATH"              envDefault:"/ready-to-serve"`
	CheckInterval    time.Duration `env:"CHECK_INTERVAL"    envDefault:"2s"`
	CheckTimeout     time.Duration `env:"CHECK_TIMEOUT"     envDefault:"3s"`
	StaleAfter       time.Duration `env:"STALE_AFTER"       envDefault:"10s"`
	FailureThreshold int           `env:"FAILURE_THRESHOLD" envDefault:"1"`
	LogLevel         string        `env:"LOG_LEVEL"         envDefault:"info"`
	// AuthToken, when set, is the token every caller must present in the Auth
	// header. It is a secret: nothing may log it.
	AuthToken string `env:"AUTH_TOKEN"`
}

// Load reads the configuration from the environment and validates it. Any
// invalid value is a fatal error: the caller is expected to exit non-zero
// instead of falling back to a default.
func Load() (*Config, error) {
	// An empty value must not quietly turn authentication off: a secret that
	// resolved to nothing is a mistake to report, not a request to disable it.
	if value, set := os.LookupEnv(EnvPrefix + "AUTH_TOKEN"); set && value == "" {
		return nil, fmt.Errorf("%sAUTH_TOKEN: is set but empty; unset it to disable token authentication", EnvPrefix)
	}

	var cfg Config
	if err := env.ParseWithOptions(&cfg, env.Options{Prefix: EnvPrefix}); err != nil {
		return nil, withEnvNames(err)
	}
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	return &cfg, nil
}

// SlogLevel maps the configured level name onto a slog level. The name is
// validated by Load, so an unknown value here can only come from a hand-built
// Config and falls back to info.
func (c *Config) SlogLevel() slog.Level {
	level, ok := logLevels[strings.ToLower(c.LogLevel)]
	if !ok {
		return slog.LevelInfo
	}
	return level
}

// Warnings returns non-fatal advisories about the effective configuration.
// The caller logs them at start-up.
func (c *Config) Warnings() []string {
	var warnings []string
	if minStale := c.CheckInterval + c.CheckTimeout; c.StaleAfter <= minStale {
		warnings = append(warnings, fmt.Sprintf(
			"%sSTALE_AFTER (%s) leaves no slack over %sCHECK_INTERVAL + %sCHECK_TIMEOUT (%s): "+
				"a slow probe can make the retained result look stale and the gate answer 503",
			EnvPrefix, c.StaleAfter, EnvPrefix, EnvPrefix, minStale))
	}
	return warnings
}

// LogValue renders the effective configuration as a single structured log
// attribute. The token is reported only as set or unset.
func (c *Config) LogValue() slog.Value {
	return slog.GroupValue(
		slog.Int("port", c.Port),
		slog.Int("metrics_port", c.MetricsPort),
		slog.String("check_url", c.CheckURL),
		slog.String("path", c.Path),
		slog.String("check_interval", c.CheckInterval.String()),
		slog.String("check_timeout", c.CheckTimeout.String()),
		slog.String("stale_after", c.StaleAfter.String()),
		slog.Int("failure_threshold", c.FailureThreshold),
		slog.String("log_level", c.LogLevel),
		slog.Bool("auth_token_set", c.AuthToken != ""),
	)
}

// withEnvNames rewrites the parse errors of the env library, which name the Go
// struct field, so that they name the environment variable the operator
// actually set.
func withEnvNames(err error) error {
	var aggregate env.AggregateError
	if !errors.As(err, &aggregate) {
		return err
	}

	messages := make([]string, 0, len(aggregate.Errors))
	for _, inner := range aggregate.Errors {
		var parseErr env.ParseError
		if errors.As(inner, &parseErr) {
			messages = append(messages, fmt.Sprintf("%s: %v", envName(parseErr.Name), parseErr.Err))
			continue
		}
		messages = append(messages, inner.Error())
	}
	return errors.New(strings.Join(messages, "; "))
}

// envName maps a Config field name onto its environment variable.
func envName(field string) string {
	structField, ok := reflect.TypeOf(Config{}).FieldByName(field)
	if !ok {
		return field
	}
	tag, _, _ := strings.Cut(structField.Tag.Get("env"), ",")
	return EnvPrefix + tag
}

var logLevels = map[string]slog.Level{
	"debug": slog.LevelDebug,
	"info":  slog.LevelInfo,
	"warn":  slog.LevelWarn,
	"error": slog.LevelError,
}

func (c *Config) validate() error {
	if c.Port < 1 || c.Port > 65535 {
		return fmt.Errorf("%sPORT: %d is out of range 1..65535", EnvPrefix, c.Port)
	}
	if c.MetricsPort < 1 || c.MetricsPort > 65535 {
		return fmt.Errorf("%sMETRICS_PORT: %d is out of range 1..65535", EnvPrefix, c.MetricsPort)
	}
	if c.MetricsPort == c.Port {
		return fmt.Errorf("%sMETRICS_PORT: %d is already taken by %sPORT", EnvPrefix, c.MetricsPort, EnvPrefix)
	}

	parsed, err := url.Parse(c.CheckURL)
	switch {
	case err != nil:
		return fmt.Errorf("%sCHECK_URL: %w", EnvPrefix, err)
	case parsed.Scheme != "http" && parsed.Scheme != "https":
		return fmt.Errorf("%sCHECK_URL: %q must use the http or https scheme", EnvPrefix, c.CheckURL)
	case parsed.Host == "":
		return fmt.Errorf("%sCHECK_URL: %q has no host", EnvPrefix, c.CheckURL)
	}

	if !strings.HasPrefix(c.Path, "/") {
		return fmt.Errorf("%sPATH: %q must start with /", EnvPrefix, c.Path)
	}

	for _, d := range []struct {
		name  string
		value time.Duration
	}{
		{"CHECK_INTERVAL", c.CheckInterval},
		{"CHECK_TIMEOUT", c.CheckTimeout},
		{"STALE_AFTER", c.StaleAfter},
	} {
		if d.value <= 0 {
			return fmt.Errorf("%s%s: %s must be positive", EnvPrefix, d.name, d.value)
		}
	}

	if c.FailureThreshold < 1 {
		return fmt.Errorf("%sFAILURE_THRESHOLD: %d must be at least 1", EnvPrefix, c.FailureThreshold)
	}

	if _, ok := logLevels[strings.ToLower(c.LogLevel)]; !ok {
		return fmt.Errorf("%sLOG_LEVEL: %q must be one of debug, info, warn, error", EnvPrefix, c.LogLevel)
	}

	// The messages below never quote the token: it is a secret.
	if c.AuthToken != "" {
		if len(c.AuthToken) < minAuthTokenLength {
			return fmt.Errorf("%sAUTH_TOKEN: must be at least %d characters long", EnvPrefix, minAuthTokenLength)
		}
		// HTTP trims spaces around a header value and cannot carry control
		// characters, so such a token could never match.
		for _, b := range []byte(c.AuthToken) {
			if b < '!' || b > '~' {
				return fmt.Errorf("%sAUTH_TOKEN: must consist of printable ASCII characters without spaces", EnvPrefix)
			}
		}
	}

	return nil
}
