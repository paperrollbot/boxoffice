package config

import (
	"strings"
	"testing"
	"time"
)

func TestLoad_UsesDefaults(t *testing.T) {
	t.Setenv("DATABASE_URL", "postgres://localhost/boxoffice")

	cfg, err := Load()

	if err != nil {
		t.Fatal(err)
	}
	if cfg.HoldTTL != 10*time.Minute || cfg.HTTPAddr != ":8080" || cfg.MaxSeatsPerHold != 6 {
		t.Fatalf("unexpected defaults: %+v", cfg)
	}
}

func TestLoad_ReportsEveryProblemAtOnce(t *testing.T) {
	t.Setenv("DATABASE_URL", "")
	t.Setenv("HOLD_TTL", "ten minutes")
	t.Setenv("RATE_LIMIT_BURST", "lots")

	_, err := Load()

	if err == nil {
		t.Fatal("Load() succeeded with invalid configuration")
	}
	for _, want := range []string{"DATABASE_URL is required", "HOLD_TTL", "RATE_LIMIT_BURST"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q does not mention %s", err, want)
		}
	}
}
