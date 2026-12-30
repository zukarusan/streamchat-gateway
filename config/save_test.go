package config

import (
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/zukarusan/streamchat-gateway/chat"
)

func TestRuntimeConfigSaveRoundtripAndNoSecrets(t *testing.T) {
	cfg := testStartupConfig()
	cfg.Storage = StorageConfig{
		Driver: "sqlite",
		SQLite: SQLiteConfig{
			Path:          "./data/test.db",
			WALMode:       true,
			RetentionDays: 30,
		},
	}
	cfg.Filter.BlockedRegex = []string{`(?i)https?://scam\.example`, `^bad`}
	cfg.Platforms.Twitch.Channels = []string{"ch_alpha", "ch_beta"}
	cfg.Platforms.YouTube.VideoIDs = []string{"dQw4w9WgXcQ"}
	cfg.Platforms.YouTube.LiveChatIDs = []string{"Cg0KC_chat1"}
	cfg.Platforms.Kick.ChatroomIDs = []string{"123456"}

	mgr := NewRuntimeConfigManager(cfg, RuntimeConfigHooks{})
	dir := t.TempDir()
	path := filepath.Join(dir, "config.yaml")
	mgr.SetConfigPath(path)

	patch := `{
		"filter": {"blocked_users": ["nightbot", "moobot"]},
		"pubsub": {"publish_filter": {"events": ["chat", "superchat"], "users": ["vip"], "platforms": ["twitch", "youtube"]}},
		"emotes": {"enabled": true, "ttl": "45m"},
		"media": {"enabled": true, "max_bytes": 1048576},
		"platforms": {
			"twitch": {"enabled": true, "username": "savedbot"},
			"youtube": {"enabled": true, "use_official_api": true, "poll_interval": "5s"},
			"kick": {"enabled": true, "pusher_url": "wss://ws.example.com/app/key"}
		}
	}`
	if _, err := mgr.Apply([]byte(patch)); err != nil {
		t.Fatalf("Apply: %v", err)
	}

	savedPath, err := mgr.Save()
	if err != nil {
		t.Fatalf("Save: %v", err)
	}
	if savedPath != filepath.Clean(path) {
		t.Fatalf("savedPath = %q, want %q", savedPath, filepath.Clean(path))
	}

	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	rawStr := string(raw)
	for _, forbidden := range []string{
		"super-secret-admin-token",
		"super-secret-media-hmac",
		"oauth:super-secret-twitch",
		"super-secret-yt-key",
		"super-secret-yt-oauth",
		"super-secret-kick-token",
		"admin_token",
		"media_proxy_secret",
		"oauth_token",
		"api_key",
		"user_access_token",
		"secret:",
	} {
		if strings.Contains(rawStr, forbidden) {
			t.Fatalf("saved config leaked %q:\n%s", forbidden, rawStr)
		}
	}

	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("ReadDir: %v", err)
	}
	for _, e := range entries {
		if strings.HasPrefix(e.Name(), ".streamchat-config-") {
			t.Fatalf("leftover temp file %q", e.Name())
		}
	}

	loaded, err := Load(path)
	if err != nil {
		t.Fatalf("Load(saved): %v", err)
	}

	if loaded.Server.HTTPAddr != ":18080" || loaded.Server.GRPCAddr != ":19090" {
		t.Fatalf("server mismatch: %+v", loaded.Server)
	}
	if loaded.Hub.HistorySize != 2000 {
		t.Fatalf("hub mismatch: %+v", loaded.Hub)
	}
	if loaded.Storage.Driver != "sqlite" || loaded.Storage.SQLite.Path != "./data/test.db" || !loaded.Storage.SQLite.WALMode || loaded.Storage.SQLite.RetentionDays != 30 {
		t.Fatalf("storage mismatch: %+v", loaded.Storage)
	}
	if !slices.Equal(loaded.Filter.BlockedUsers, []string{"nightbot", "moobot"}) ||
		!slices.Equal(loaded.Filter.BlockedWords, []string{"spam"}) ||
		!slices.Equal(loaded.Filter.BlockedRegex, []string{`(?i)https?://scam\.example`, `^bad`}) {
		t.Fatalf("filter mismatch: %+v", loaded.Filter)
	}
	if !slices.Equal(loaded.PubSub.PublishFilter.Events, []chat.EventType{chat.EventChat, chat.EventSuperchat}) ||
		!slices.Equal(loaded.PubSub.PublishFilter.Users, []string{"vip"}) ||
		!slices.Equal(loaded.PubSub.PublishFilter.Platforms, []chat.Platform{chat.PlatformTwitch, chat.PlatformYouTube}) {
		t.Fatalf("publish_filter mismatch: %+v", loaded.PubSub.PublishFilter)
	}
	if !loaded.Emotes.Enabled || loaded.Emotes.TTL != 45*time.Minute {
		t.Fatalf("emotes mismatch: %+v", loaded.Emotes)
	}
	if !loaded.Media.Enabled || loaded.Media.MaxBytes != 1048576 {
		t.Fatalf("media mismatch: %+v", loaded.Media)
	}
	if !loaded.Platforms.Twitch.Enabled || loaded.Platforms.Twitch.Username != "savedbot" ||
		!slices.Equal(loaded.Platforms.Twitch.Channels, []string{"ch_alpha", "ch_beta"}) {
		t.Fatalf("twitch mismatch: %+v", loaded.Platforms.Twitch)
	}
	if !loaded.Platforms.YouTube.Enabled || !loaded.Platforms.YouTube.UseOfficialAPI ||
		loaded.Platforms.YouTube.PollInterval != 5*time.Second ||
		!slices.Equal(loaded.Platforms.YouTube.VideoIDs, []string{"dQw4w9WgXcQ"}) ||
		!slices.Equal(loaded.Platforms.YouTube.LiveChatIDs, []string{"Cg0KC_chat1"}) {
		t.Fatalf("youtube mismatch: %+v", loaded.Platforms.YouTube)
	}
	if !loaded.Platforms.Kick.Enabled || loaded.Platforms.Kick.PusherURL != "wss://ws.example.com/app/key" ||
		!slices.Equal(loaded.Platforms.Kick.ChatroomIDs, []string{"123456"}) {
		t.Fatalf("kick mismatch: %+v", loaded.Platforms.Kick)
	}
}

func TestRuntimeConfigSaveMissingPath(t *testing.T) {
	mgr := NewRuntimeConfigManager(testStartupConfig(), RuntimeConfigHooks{})
	if _, err := mgr.Save(); !errors.Is(err, ErrNoConfigPath) {
		t.Fatalf("Save() err = %v, want ErrNoConfigPath", err)
	}
	mgr.SetConfigPath("   ")
	if _, err := mgr.Save(); !errors.Is(err, ErrNoConfigPath) {
		t.Fatalf("Save() whitespace path err = %v, want ErrNoConfigPath", err)
	}
}

func TestRuntimeConfigSaveRejectsSymlink(t *testing.T) {
	dir := t.TempDir()
	realPath := filepath.Join(dir, "real.yaml")
	const sentinel = "sentinel: keep\n"
	if err := os.WriteFile(realPath, []byte(sentinel), 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	linkPath := filepath.Join(dir, "config.yaml")
	if err := os.Symlink(realPath, linkPath); err != nil {
		t.Skipf("symlinks unsupported in this environment: %v", err)
	}

	mgr := NewRuntimeConfigManager(testStartupConfig(), RuntimeConfigHooks{})
	mgr.SetConfigPath(linkPath)
	if _, err := mgr.Save(); !errors.Is(err, ErrConfigReadOnly) {
		t.Fatalf("Save() on symlink err = %v, want ErrConfigReadOnly", err)
	}

	got, err := os.ReadFile(realPath)
	if err != nil {
		t.Fatalf("ReadFile(realPath): %v", err)
	}
	if string(got) != sentinel {
		t.Fatalf("symlink target was modified: %q", string(got))
	}
}

func TestRuntimeConfigSaveReadOnlyAndPreserveMode(t *testing.T) {
	dir := t.TempDir()
	roPath := filepath.Join(dir, "readonly.yaml")
	const sentinel = "original: true\n"
	if err := os.WriteFile(roPath, []byte(sentinel), 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	if err := os.Chmod(roPath, 0o444); err != nil {
		t.Fatalf("Chmod 0444: %v", err)
	}
	t.Cleanup(func() {
		_ = os.Chmod(roPath, 0o600)
	})

	mgr := NewRuntimeConfigManager(testStartupConfig(), RuntimeConfigHooks{})
	mgr.SetConfigPath(roPath)
	if _, err := mgr.Save(); !errors.Is(err, ErrConfigReadOnly) {
		t.Fatalf("Save() on read-only file err = %v, want ErrConfigReadOnly", err)
	}
	got, err := os.ReadFile(roPath)
	if err != nil {
		t.Fatalf("ReadFile(roPath): %v", err)
	}
	if string(got) != sentinel {
		t.Fatalf("read-only file was modified: %q", string(got))
	}

	rwPath := filepath.Join(dir, "writable.yaml")
	if err := os.WriteFile(rwPath, []byte("initial: true\n"), 0o644); err != nil {
		t.Fatalf("WriteFile rwPath: %v", err)
	}
	mgr.SetConfigPath(rwPath)
	if _, err := mgr.Save(); err != nil {
		t.Fatalf("Save() rwPath: %v", err)
	}
	if runtime.GOOS != "windows" {
		info, err := os.Stat(rwPath)
		if err != nil {
			t.Fatalf("Stat rwPath: %v", err)
		}
		if info.Mode().Perm() != 0o644 {
			t.Fatalf("mode = %o, want 0644", info.Mode().Perm())
		}
	}
}
