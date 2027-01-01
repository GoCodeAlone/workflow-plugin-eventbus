package pgchannel_test

import (
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// OpenConnection delegates DSN interpretation to pgxpool.ParseConfig.
// Pin libpq-compatible URI decoding and the existing TLS/timeout options
// without constructing a pool, dialing, or consulting ambient PG credentials.
func TestPGChannelLibpqConfigWire(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("USERPROFILE", home)
	for _, entry := range os.Environ() {
		key, _, _ := strings.Cut(entry, "=")
		if strings.HasPrefix(key, "PG") {
			t.Setenv(key, "")
			if err := os.Unsetenv(key); err != nil {
				t.Fatal("clear inherited PostgreSQL fixture environment")
			}
		}
	}
	const dsn = "postgres://fixture-user@127.0.0.1:5432/eventbus?password=synthetic+plus%2Bencoded&application_name=eventbus%20fixture+plus&sslmode=require&connect_timeout=7"
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		t.Fatal("synthetic PostgreSQL URI refused")
	}
	c := cfg.ConnConfig
	if c.Host != "127.0.0.1" || c.Port != 5432 || c.User != "fixture-user" || c.Database != "eventbus" {
		t.Fatal("PostgreSQL connection identity changed")
	}
	if c.Password != "synthetic+plus+encoded" || c.RuntimeParams["application_name"] != "eventbus fixture+plus" {
		t.Fatal("PostgreSQL URI literal plus or percent decoding changed")
	}
	if c.TLSConfig == nil || c.ConnectTimeout != 7*time.Second {
		t.Fatal("PostgreSQL TLS or timeout option changed")
	}
}
