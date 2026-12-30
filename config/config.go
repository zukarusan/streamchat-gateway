package config

import (
	"fmt"
	"strings"
	"time"

	"github.com/spf13/viper"

	"github.com/zukarusan/streamchat-gateway/chat"
)

type Config struct {
	Server    ServerConfig   `mapstructure:"server"`
	Hub       HubConfig      `mapstructure:"hub"`
	Storage   StorageConfig  `mapstructure:"storage"`
	Filter    FilterConfig   `mapstructure:"filter"`
	PubSub    PubSubConfig   `mapstructure:"pubsub"`
	Emotes    EmotesConfig   `mapstructure:"emotes"`
	Media     MediaConfig    `mapstructure:"media"`
	Platforms PlatformConfig `mapstructure:"platforms"`
}

type StorageConfig struct {
	Driver string       `mapstructure:"driver"`
	SQLite SQLiteConfig `mapstructure:"sqlite"`
}

type SQLiteConfig struct {
	Path          string `mapstructure:"path"`
	WALMode       bool   `mapstructure:"wal_mode"`
	RetentionDays int    `mapstructure:"retention_days"`
}

type EmotesConfig struct {
	Enabled bool          `mapstructure:"enabled"`
	TTL     time.Duration `mapstructure:"ttl"`
}

type MediaConfig struct {
	Enabled  bool   `mapstructure:"enabled"`
	MaxBytes int64  `mapstructure:"max_bytes"`
	Secret   string `mapstructure:"secret"`
}

type ServerConfig struct {
	HTTPAddr           string `mapstructure:"http_addr"`
	GRPCAddr           string `mapstructure:"grpc_addr"`
	AdminToken         string `mapstructure:"admin_token"`
	AllowInsecureAdmin bool   `mapstructure:"allow_insecure_admin"`
}

type HubConfig struct {
	HistorySize int `mapstructure:"history_size"`
}

type FilterConfig struct {
	BlockedUsers []string `mapstructure:"blocked_users"`
	BlockedWords []string `mapstructure:"blocked_words"`
	BlockedRegex []string `mapstructure:"blocked_regex"`
}

type PubSubConfig struct {
	// Only messages matching PublishFilter are broadcast to realtime subscribers.
	// Leave empty to publish all non-blocked messages (subscribers still filter per request).
	PublishFilter chat.Filter `mapstructure:"publish_filter"`
}

type PlatformConfig struct {
	Twitch  TwitchConfig  `mapstructure:"twitch"`
	YouTube YouTubeConfig `mapstructure:"youtube"`
	Kick    KickConfig    `mapstructure:"kick"`
}

type TwitchConfig struct {
	Enabled    bool     `mapstructure:"enabled"`
	Channels   []string `mapstructure:"channels"`
	Username   string   `mapstructure:"username"`
	OAuthToken string   `mapstructure:"oauth_token"`
}

type YouTubeConfig struct {
	Enabled        bool          `mapstructure:"enabled"`
	UseOfficialAPI bool          `mapstructure:"use_official_api"`
	VideoIDs       []string      `mapstructure:"video_ids"`
	APIKey         string        `mapstructure:"api_key"`
	OAuthToken     string        `mapstructure:"oauth_token"`
	LiveChatIDs    []string      `mapstructure:"live_chat_ids"`
	PollInterval   time.Duration `mapstructure:"poll_interval"`
}

type KickConfig struct {
	Enabled         bool     `mapstructure:"enabled"`
	ChatroomIDs     []string `mapstructure:"chatroom_ids"`
	PusherURL       string   `mapstructure:"pusher_url"`
	UserAccessToken string   `mapstructure:"user_access_token"`
}

func Load(path string) (Config, error) {
	v := viper.New()
	v.SetDefault("server.http_addr", ":18080")
	v.SetDefault("server.grpc_addr", ":19090")
	v.SetDefault("server.allow_insecure_admin", false)
	v.SetDefault("hub.history_size", 2000)
	v.SetDefault("storage.driver", "memory")
	v.SetDefault("storage.sqlite.path", "./data/streamchat.db")
	v.SetDefault("storage.sqlite.wal_mode", true)
	v.SetDefault("storage.sqlite.retention_days", 7)
	v.SetDefault("emotes.enabled", false)
	v.SetDefault("emotes.ttl", time.Hour)
	v.SetDefault("media.enabled", false)
	v.SetDefault("media.max_bytes", int64(5<<20))
	v.SetDefault("platforms.youtube.use_official_api", false)
	v.SetDefault("platforms.youtube.poll_interval", 3*time.Second)

	v.SetEnvKeyReplacer(strings.NewReplacer(".", "_"))
	v.AutomaticEnv()

	// Bind common flat secret env vars for K8s Secret envFrom convenience.
	envBindings := map[string]string{
		"server.http_addr":                   "HTTP_ADDR",
		"server.grpc_addr":                   "GRPC_ADDR",
		"server.admin_token":                 "ADMIN_TOKEN",
		"server.allow_insecure_admin":        "ALLOW_INSECURE_ADMIN",
		"storage.driver":                     "STORAGE_DRIVER",
		"storage.sqlite.path":                "STORAGE_SQLITE_PATH",
		"storage.sqlite.wal_mode":            "STORAGE_SQLITE_WAL_MODE",
		"storage.sqlite.retention_days":      "STORAGE_SQLITE_RETENTION_DAYS",
		"media.secret":                       "MEDIA_PROXY_SECRET",
		"platforms.twitch.oauth_token":       "TWITCH_OAUTH_TOKEN",
		"platforms.youtube.use_official_api": "YOUTUBE_USE_OFFICIAL_API",
		"platforms.youtube.api_key":          "YOUTUBE_API_KEY",
		"platforms.youtube.oauth_token":      "YOUTUBE_OAUTH_TOKEN",
		"platforms.kick.user_access_token":   "KICK_USER_ACCESS_TOKEN",
	}
	for key, env := range envBindings {
		if err := v.BindEnv(key, env); err != nil {
			return Config{}, fmt.Errorf("bind env %s: %w", env, err)
		}
	}

	if path != "" {
		v.SetConfigFile(path)
		if err := v.ReadInConfig(); err != nil {
			return Config{}, fmt.Errorf("read config %s: %w", path, err)
		}
	}

	var cfg Config
	if err := v.Unmarshal(&cfg); err != nil {
		return Config{}, fmt.Errorf("unmarshal config: %w", err)
	}

	cfg.Storage.Driver = strings.ToLower(strings.TrimSpace(cfg.Storage.Driver))
	if cfg.Storage.Driver == "" {
		cfg.Storage.Driver = "memory"
	}
	switch cfg.Storage.Driver {
	case "memory":
	case "sqlite":
		if strings.TrimSpace(cfg.Storage.SQLite.Path) == "" {
			return Config{}, fmt.Errorf("invalid storage.sqlite.path: must not be empty when storage.driver is \"sqlite\"")
		}
	default:
		return Config{}, fmt.Errorf("invalid storage.driver %q: must be \"memory\" or \"sqlite\"", cfg.Storage.Driver)
	}
	if cfg.Storage.SQLite.RetentionDays < 0 {
		return Config{}, fmt.Errorf("invalid storage.sqlite.retention_days %d: must be >= 0", cfg.Storage.SQLite.RetentionDays)
	}

	return cfg, nil
}
