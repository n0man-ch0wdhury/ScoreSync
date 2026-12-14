package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func setBase(t *testing.T) {
	t.Helper()
	t.Setenv("DATABASE_URL", "postgres://u:p@localhost:5432/db")
	t.Setenv("JWT_SECRET", strings.Repeat("s", 32))
}

func TestLoadDefaults(t *testing.T) {
	setBase(t)
	c, err := Load(true)
	if err != nil {
		t.Fatal(err)
	}
	if c.HTTP.Addr != ":8080" || c.Auth.AccessTTL != 15*time.Minute || c.Leaderboard.Timezone != time.UTC {
		t.Fatalf("unexpected defaults: %+v", c.HTTP)
	}
}

func TestSecretFromFile(t *testing.T) {
	setBase(t)
	p := filepath.Join(t.TempDir(), "jwt")
	if err := os.WriteFile(p, []byte(strings.Repeat("f", 40)+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("JWT_SECRET", "")
	t.Setenv("JWT_SECRET_FILE", p)
	c, err := Load(true)
	if err != nil {
		t.Fatal(err)
	}
	if string(c.Auth.JWTSecret) != strings.Repeat("f", 40) {
		t.Fatalf("secret file not used or newline not trimmed: %q", c.Auth.JWTSecret)
	}
}

func TestValidationErrorsAreAggregated(t *testing.T) {
	setBase(t)
	t.Setenv("JWT_SECRET", "short")
	t.Setenv("HTTP_MAX_IN_FLIGHT", "abc")
	t.Setenv("LEADERBOARD_TIMEZONE", "Mars/Olympus")
	_, err := Load(true)
	if err == nil {
		t.Fatal("expected error")
	}
	for _, want := range []string{"HTTP_MAX_IN_FLIGHT", "LEADERBOARD_TIMEZONE", "JWT_SECRET"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q does not mention %s", err, want)
		}
	}
}

func TestShortSecretRejectedOnlyWhenAuthRequired(t *testing.T) {
	setBase(t)
	t.Setenv("JWT_SECRET", "short")
	if _, err := Load(true); err == nil || !strings.Contains(err.Error(), "JWT_SECRET") {
		t.Fatalf("want JWT_SECRET error, got %v", err)
	}
	if _, err := Load(false); err != nil {
		t.Fatalf("migrate-style load should not need JWT secret: %v", err)
	}
}

func TestProductionRejectsWildcardCORS(t *testing.T) {
	setBase(t)
	t.Setenv("APP_ENV", "production")
	t.Setenv("CORS_ALLOWED_ORIGINS", "https://app.example.com, *")
	if _, err := Load(true); err == nil {
		t.Fatal("wildcard CORS accepted in production")
	}
}

func TestTrustedProxiesAcceptBareIPs(t *testing.T) {
	setBase(t)
	t.Setenv("TRUSTED_PROXIES", "10.0.0.0/8, 172.18.0.5")
	c, err := Load(true)
	if err != nil {
		t.Fatal(err)
	}
	if len(c.HTTP.TrustedProxies) != 2 || c.HTTP.TrustedProxies[1].Bits() != 32 {
		t.Fatalf("got %v", c.HTTP.TrustedProxies)
	}
}
