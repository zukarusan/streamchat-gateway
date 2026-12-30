package config

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/zukarusan/streamchat-gateway/chat"
)

func TestLoadViperAndEnvOverride(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.yaml")
	yaml := `
server:
  http_addr: ":8081"
hub:
  history_size: 500
pubsub:
  publish_filter:
    events: ["superchat", "sub"]
platforms:
  youtube:
    enabled: true
    video_ids: ["dQw4w9WgXcQ"]
    poll_interval: 10s
`
	if err := os.WriteFile(path, []byte(yaml), 0o600); err != nil {
		t.Fatalf("write temp config: %v", err)
	}
	t.Setenv("ADMIN_TOKEN", "env-secret")
	t.Setenv("ALLOW_INSECURE_ADMIN", "true")
	t.Setenv("MEDIA_PROXY_SECRET", "media-hmac-secret")
	t.Setenv("TWITCH_OAUTH_TOKEN", "oauth:abc")
	t.Setenv("YOUTUBE_USE_OFFICIAL_API", "true")

	cfg, err := Load(path)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.Server.HTTPAddr != ":8081" || cfg.Server.GRPCAddr != ":19090" {
		t.Fatalf("server = %+v", cfg.Server)
	}
	if cfg.Server.AdminToken != "env-secret" || !cfg.Server.AllowInsecureAdmin || cfg.Platforms.Twitch.OAuthToken != "oauth:abc" {
		t.Fatalf("env override failed: admin=%q allowInsecure=%v twitch=%q", cfg.Server.AdminToken, cfg.Server.AllowInsecureAdmin, cfg.Platforms.Twitch.OAuthToken)
	}
	if cfg.Hub.HistorySize != 500 || cfg.Platforms.YouTube.PollInterval != 10*time.Second || !cfg.Platforms.YouTube.UseOfficialAPI || len(cfg.Platforms.YouTube.VideoIDs) != 1 {
		t.Fatalf("hub/yt = %+v %+v", cfg.Hub, cfg.Platforms.YouTube)
	}
	if len(cfg.PubSub.PublishFilter.Events) != 2 || cfg.PubSub.PublishFilter.Events[0] != chat.EventSuperchat {
		t.Fatalf("publish filter = %+v", cfg.PubSub.PublishFilter)
	}
	if cfg.Emotes.Enabled || cfg.Emotes.TTL != time.Hour {
		t.Fatalf("emotes defaults = %+v", cfg.Emotes)
	}
	if cfg.Media.Enabled || cfg.Media.MaxBytes != 5<<20 || cfg.Media.Secret != "media-hmac-secret" {
		t.Fatalf("media config = %+v", cfg.Media)
	}
	if cfg.Storage.Driver != "memory" || cfg.Storage.SQLite.Path != "./data/streamchat.db" || !cfg.Storage.SQLite.WALMode || cfg.Storage.SQLite.RetentionDays != 7 {
		t.Fatalf("storage defaults = %+v", cfg.Storage)
	}
}

func TestLoadStorageConfigAndValidation(t *testing.T) {
	dir := t.TempDir()

	// Valid sqlite config with env overrides.
	sqliteYAML := filepath.Join(dir, "sqlite.yaml")
	if err := os.WriteFile(sqliteYAML, []byte("storage:\n  driver: sqlite\n"), 0o600); err != nil {
		t.Fatalf("write sqlite.yaml: %v", err)
	}
	t.Setenv("STORAGE_DRIVER", "sqlite")
	t.Setenv("STORAGE_SQLITE_PATH", filepath.Join(dir, "custom.db"))
	t.Setenv("STORAGE_SQLITE_WAL_MODE", "false")
	t.Setenv("STORAGE_SQLITE_RETENTION_DAYS", "14")

	cfg, err := Load(sqliteYAML)
	if err != nil {
		t.Fatalf("Load(sqlite): %v", err)
	}
	if cfg.Storage.Driver != "sqlite" || cfg.Storage.SQLite.WALMode || cfg.Storage.SQLite.RetentionDays != 14 {
		t.Fatalf("unexpected storage config: %+v", cfg.Storage)
	}

	// Invalid driver rejected.
	t.Setenv("STORAGE_DRIVER", "postgres")
	if _, err := Load(""); err == nil {
		t.Fatal("expected error for invalid storage.driver")
	}

	// Empty sqlite path rejected when driver == sqlite.
	t.Setenv("STORAGE_DRIVER", "sqlite")
	t.Setenv("STORAGE_SQLITE_PATH", "   ")
	if _, err := Load(""); err == nil {
		t.Fatal("expected error for empty storage.sqlite.path")
	}

	// Negative retention_days rejected.
	t.Setenv("STORAGE_DRIVER", "memory")
	t.Setenv("STORAGE_SQLITE_RETENTION_DAYS", "-1")
	if _, err := Load(""); err == nil {
		t.Fatal("expected error for negative storage.sqlite.retention_days")
	}
}
