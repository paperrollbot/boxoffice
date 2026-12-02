// Package config reads the service's settings from environment variables.
package config

import (
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strconv"
	"time"
)

// Config is every setting the service reads at startup.
type Config struct {
	HTTPAddr    string
	DatabaseURL string
	PSPBaseURL  string
	LogLevel    slog.Level

	HoldTTL         time.Duration
	MaxSeatsPerHold int

	ReaperInterval       time.Duration
	OutboxInterval       time.Duration
	AvailabilityCacheTTL time.Duration

	RateLimitPerSecond float64
	RateLimitBurst     int

	// ShutdownDrainDelay is how long to keep serving after readiness turns
	// red, so the load balancer notices before connections are closed.
	ShutdownDrainDelay time.Duration
	ShutdownTimeout    time.Duration
}

// Load reads the configuration. It reports every invalid variable at once
// rather than stopping at the first, so a bad deploy is fixed in one round.
func Load() (Config, error) {
	var env env
	cfg := Config{
		HTTPAddr:    env.str("HTTP_ADDR", ":8080"),
		DatabaseURL: env.required("DATABASE_URL"),
		PSPBaseURL:  env.str("PSP_BASE_URL", "http://localhost:8081"),
		LogLevel:    env.logLevel("LOG_LEVEL", slog.LevelInfo),

		HoldTTL:         env.duration("HOLD_TTL", 10*time.Minute),
		MaxSeatsPerHold: env.int("MAX_SEATS_PER_HOLD", 6),

		ReaperInterval:       env.duration("REAPER_INTERVAL", 5*time.Second),
		OutboxInterval:       env.duration("OUTBOX_INTERVAL", time.Second),
		AvailabilityCacheTTL: env.duration("AVAILABILITY_CACHE_TTL", time.Second),

		RateLimitPerSecond: env.float("RATE_LIMIT_PER_SECOND", 2),
		RateLimitBurst:     env.int("RATE_LIMIT_BURST", 5),

		ShutdownDrainDelay: env.duration("SHUTDOWN_DRAIN_DELAY", 0),
		ShutdownTimeout:    env.duration("SHUTDOWN_TIMEOUT", 15*time.Second),
	}
	return cfg, errors.Join(env.errs...)
}

// env reads variables and collects every problem it finds.
type env struct {
	errs []error
}

func (e *env) str(name, fallback string) string {
	if v, ok := os.LookupEnv(name); ok && v != "" {
		return v
	}
	return fallback
}

func (e *env) required(name string) string {
	v := os.Getenv(name)
	if v == "" {
		e.errs = append(e.errs, fmt.Errorf("%s is required", name))
	}
	return v
}

func (e *env) duration(name string, fallback time.Duration) time.Duration {
	return parse(e, name, fallback, time.ParseDuration)
}

func (e *env) int(name string, fallback int) int {
	return parse(e, name, fallback, strconv.Atoi)
}

func (e *env) float(name string, fallback float64) float64 {
	return parse(e, name, fallback, func(s string) (float64, error) { return strconv.ParseFloat(s, 64) })
}

func (e *env) logLevel(name string, fallback slog.Level) slog.Level {
	return parse(e, name, fallback, func(s string) (slog.Level, error) {
		var l slog.Level
		err := l.UnmarshalText([]byte(s))
		return l, err
	})
}

func parse[T any](e *env, name string, fallback T, parseFn func(string) (T, error)) T {
	raw, ok := os.LookupEnv(name)
	if !ok || raw == "" {
		return fallback
	}
	v, err := parseFn(raw)
	if err != nil {
		e.errs = append(e.errs, fmt.Errorf("%s=%q is invalid: %w", name, raw, err))
		return fallback
	}
	return v
}
