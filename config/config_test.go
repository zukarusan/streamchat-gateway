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
	if cfg.Server.AdminToken != "env-secret" || cfg.Platforms.Twitch.OAuthToken != "oauth:abc" {
		t.Fatalf("env override failed: admin=%q twitch=%q", cfg.Server.AdminToken, cfg.Platforms.Twitch.OAuthToken)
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
}
