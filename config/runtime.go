package config

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/zukarusan/streamchat-gateway/chat"
)

var (
	ErrNoConfigPath   = errors.New("no config file path configured")
	ErrConfigReadOnly = errors.New("config file is read-only")
)

const (
	defaultEmotesTTL           = time.Hour
	defaultMediaMaxBytes int64 = 5 << 20  // 5 MiB
	maxMediaMaxBytes     int64 = 50 << 20 // 50 MiB
	defaultYouTubePoll         = 3 * time.Second
	minYouTubePoll             = 500 * time.Millisecond
)

// RuntimeConfig is the non-secret runtime configuration snapshot exposed over HTTP.
type RuntimeConfig struct {
	Filter          RuntimeFilterConfig          `json:"filter"`
	PubSub          RuntimePubSubConfig          `json:"pubsub"`
	Emotes          RuntimeEmotesConfig          `json:"emotes"`
	Media           RuntimeMediaConfig           `json:"media"`
	Platforms       RuntimePlatformsConfig       `json:"platforms"`
	RestartRequired RuntimeRestartRequiredConfig `json:"restart_required"`
}

type RuntimeFilterConfig struct {
	BlockedUsers []string `json:"blocked_users"`
	BlockedWords []string `json:"blocked_words"`
	BlockedRegex []string `json:"blocked_regex"`
}

type RuntimePubSubConfig struct {
	PublishFilter RuntimePublishFilterConfig `json:"publish_filter"`
}

type RuntimePublishFilterConfig struct {
	Events    []string `json:"events"`
	Users     []string `json:"users"`
	Platforms []string `json:"platforms"`
}

type RuntimeEmotesConfig struct {
	Enabled bool   `json:"enabled"`
	TTL     string `json:"ttl"`
}

type RuntimeMediaConfig struct {
	Enabled  bool  `json:"enabled"`
	MaxBytes int64 `json:"max_bytes"`
}

type RuntimePlatformsConfig struct {
	Twitch  RuntimeTwitchConfig  `json:"twitch"`
	YouTube RuntimeYouTubeConfig `json:"youtube"`
	Kick    RuntimeKickConfig    `json:"kick"`
}

type RuntimeTwitchConfig struct {
	Enabled  bool   `json:"enabled"`
	Username string `json:"username"`
}

type RuntimeYouTubeConfig struct {
	Enabled        bool   `json:"enabled"`
	UseOfficialAPI bool   `json:"use_official_api"`
	PollInterval   string `json:"poll_interval"`
}

type RuntimeKickConfig struct {
	Enabled   bool   `json:"enabled"`
	PusherURL string `json:"pusher_url"`
}

type RuntimeRestartRequiredConfig struct {
	HTTPAddr      string `json:"http_addr"`
	GRPCAddr      string `json:"grpc_addr"`
	HistorySize   int    `json:"history_size"`
	StorageDriver string `json:"storage_driver"`
}

// YouTubeRuntimeConfig carries non-secret YouTube settings with parsed PollInterval.
type YouTubeRuntimeConfig struct {
	Enabled        bool
	UseOfficialAPI bool
	PollInterval   time.Duration
}

// RuntimeConfigPatch represents a partial update to non-secret runtime settings.
type RuntimeConfigPatch struct {
	Filter    *FilterPatch    `json:"filter"`
	PubSub    *PubSubPatch    `json:"pubsub"`
	Emotes    *EmotesPatch    `json:"emotes"`
	Media     *MediaPatch     `json:"media"`
	Platforms *PlatformsPatch `json:"platforms"`
}

type FilterPatch struct {
	BlockedUsers *[]string `json:"blocked_users"`
	BlockedWords *[]string `json:"blocked_words"`
	BlockedRegex *[]string `json:"blocked_regex"`
}

type PubSubPatch struct {
	PublishFilter *PublishFilterPatch `json:"publish_filter"`
}

type PublishFilterPatch struct {
	Events    *[]string `json:"events"`
	Users     *[]string `json:"users"`
	Platforms *[]string `json:"platforms"`
}

type EmotesPatch struct {
	Enabled *bool   `json:"enabled"`
	TTL     *string `json:"ttl"`
}

type MediaPatch struct {
	Enabled  *bool  `json:"enabled"`
	MaxBytes *int64 `json:"max_bytes"`
}

type PlatformsPatch struct {
	Twitch  *TwitchPatch  `json:"twitch"`
	YouTube *YouTubePatch `json:"youtube"`
	Kick    *KickPatch    `json:"kick"`
}

type TwitchPatch struct {
	Enabled  *bool   `json:"enabled"`
	Username *string `json:"username"`
}

type YouTubePatch struct {
	Enabled        *bool   `json:"enabled"`
	UseOfficialAPI *bool   `json:"use_official_api"`
	PollInterval   *string `json:"poll_interval"`
}

type KickPatch struct {
	Enabled   *bool   `json:"enabled"`
	PusherURL *string `json:"pusher_url"`
}

// RuntimeConfigHooks are optional callbacks invoked after validation and state commit.
type RuntimeConfigHooks struct {
	OnFilter        func(*chat.IngressPolicy)
	OnPublishFilter func(chat.Filter)
	OnEmotes        func(EmotesConfig)
	OnMedia         func(RuntimeMediaConfig)
	OnPlatforms     func(RuntimePlatformsConfig)
}

// RuntimeConfigManager holds non-secret runtime settings and applies validated patches atomically.
type RuntimeConfigManager struct {
	applyMu            sync.Mutex
	mu                 sync.RWMutex
	cfg                RuntimeConfig
	hooks              RuntimeConfigHooks
	configPath         string
	storage            StorageConfig
	twitchChannels     []string
	youtubeVideoIDs    []string
	youtubeLiveChatIDs []string
	kickChatroomIDs    []string
}

// NewRuntimeConfigManager initializes an in-memory runtime config manager from startup Config without retaining secrets.
func NewRuntimeConfigManager(cfg Config, hooks RuntimeConfigHooks) *RuntimeConfigManager {
	ttl := cfg.Emotes.TTL
	if ttl <= 0 {
		ttl = defaultEmotesTTL
	}
	maxBytes := cfg.Media.MaxBytes
	if maxBytes <= 0 {
		maxBytes = defaultMediaMaxBytes
	}
	poll := cfg.Platforms.YouTube.PollInterval
	if poll <= 0 {
		poll = defaultYouTubePoll
	}

	events := make([]string, 0, len(cfg.PubSub.PublishFilter.Events))
	for _, e := range cfg.PubSub.PublishFilter.Events {
		if s := strings.TrimSpace(string(e)); s != "" {
			events = append(events, s)
		}
	}
	platforms := make([]string, 0, len(cfg.PubSub.PublishFilter.Platforms))
	for _, p := range cfg.PubSub.PublishFilter.Platforms {
		if s := strings.TrimSpace(string(p)); s != "" {
			platforms = append(platforms, s)
		}
	}

	storageCfg := cfg.Storage
	storageCfg.Driver = strings.ToLower(strings.TrimSpace(storageCfg.Driver))
	if storageCfg.Driver == "" {
		storageCfg.Driver = "memory"
	}
	if strings.TrimSpace(storageCfg.SQLite.Path) == "" {
		storageCfg.SQLite.Path = "./data/streamchat.db"
	}

	rt := RuntimeConfig{
		Filter: RuntimeFilterConfig{
			BlockedUsers: normalizeStrings(cfg.Filter.BlockedUsers),
			BlockedWords: normalizeStrings(cfg.Filter.BlockedWords),
			BlockedRegex: normalizeRegexes(cfg.Filter.BlockedRegex),
		},
		PubSub: RuntimePubSubConfig{
			PublishFilter: RuntimePublishFilterConfig{
				Events:    events,
				Users:     normalizeStrings(cfg.PubSub.PublishFilter.Users),
				Platforms: platforms,
			},
		},
		Emotes: RuntimeEmotesConfig{
			Enabled: cfg.Emotes.Enabled,
			TTL:     ttl.String(),
		},
		Media: RuntimeMediaConfig{
			Enabled:  cfg.Media.Enabled,
			MaxBytes: maxBytes,
		},
		Platforms: RuntimePlatformsConfig{
			Twitch: RuntimeTwitchConfig{
				Enabled:  cfg.Platforms.Twitch.Enabled,
				Username: strings.TrimSpace(cfg.Platforms.Twitch.Username),
			},
			YouTube: RuntimeYouTubeConfig{
				Enabled:        cfg.Platforms.YouTube.Enabled,
				UseOfficialAPI: cfg.Platforms.YouTube.UseOfficialAPI,
				PollInterval:   poll.String(),
			},
			Kick: RuntimeKickConfig{
				Enabled:   cfg.Platforms.Kick.Enabled,
				PusherURL: strings.TrimSpace(cfg.Platforms.Kick.PusherURL),
			},
		},
		RestartRequired: RuntimeRestartRequiredConfig{
			HTTPAddr:      cfg.Server.HTTPAddr,
			GRPCAddr:      cfg.Server.GRPCAddr,
			HistorySize:   cfg.Hub.HistorySize,
			StorageDriver: storageCfg.Driver,
		},
	}

	return &RuntimeConfigManager{
		cfg:                rt,
		hooks:              hooks,
		storage:            storageCfg,
		twitchChannels:     normalizeStrings(cfg.Platforms.Twitch.Channels),
		youtubeVideoIDs:    normalizeStrings(cfg.Platforms.YouTube.VideoIDs),
		youtubeLiveChatIDs: normalizeStrings(cfg.Platforms.YouTube.LiveChatIDs),
		kickChatroomIDs:    normalizeStrings(cfg.Platforms.Kick.ChatroomIDs),
	}
}

// SetConfigPath sets the YAML config path used by Save (must come from -config or CONFIG_PATH).
func (m *RuntimeConfigManager) SetConfigPath(path string) {
	m.mu.Lock()
	m.configPath = strings.TrimSpace(path)
	m.mu.Unlock()
}

// Snapshot returns a deep copy of the current non-secret runtime configuration.
func (m *RuntimeConfigManager) Snapshot() RuntimeConfig {
	m.mu.RLock()
	snap := cloneRuntimeConfig(m.cfg)
	m.mu.RUnlock()
	return snap
}

func (m *RuntimeConfigManager) TwitchRuntime() RuntimeTwitchConfig {
	m.mu.RLock()
	tw := m.cfg.Platforms.Twitch
	m.mu.RUnlock()
	return tw
}

func (m *RuntimeConfigManager) YouTubeRuntime() YouTubeRuntimeConfig {
	m.mu.RLock()
	yt := m.cfg.Platforms.YouTube
	m.mu.RUnlock()
	poll, err := time.ParseDuration(yt.PollInterval)
	if err != nil || poll <= 0 {
		poll = defaultYouTubePoll
	}
	return YouTubeRuntimeConfig{
		Enabled:        yt.Enabled,
		UseOfficialAPI: yt.UseOfficialAPI,
		PollInterval:   poll,
	}
}

func (m *RuntimeConfigManager) KickRuntime() RuntimeKickConfig {
	m.mu.RLock()
	kc := m.cfg.Platforms.Kick
	m.mu.RUnlock()
	return kc
}

func (m *RuntimeConfigManager) EmotesRuntime() EmotesConfig {
	m.mu.RLock()
	em := m.cfg.Emotes
	m.mu.RUnlock()
	ttl, err := time.ParseDuration(em.TTL)
	if err != nil || ttl <= 0 {
		ttl = defaultEmotesTTL
	}
	return EmotesConfig{
		Enabled: em.Enabled,
		TTL:     ttl,
	}
}

func (m *RuntimeConfigManager) MediaRuntime() RuntimeMediaConfig {
	m.mu.RLock()
	mc := m.cfg.Media
	m.mu.RUnlock()
	return mc
}

// Apply decodes a strict JSON patch, validates all modified fields before mutating state,
// commits the update atomically, and dispatches configured hooks.
func (m *RuntimeConfigManager) Apply(rawPatch []byte) (RuntimeConfig, error) {
	trimmed := bytes.TrimSpace(rawPatch)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return RuntimeConfig{}, fmt.Errorf("%w: patch body must be a json object", chat.ErrInvalidInput)
	}

	dec := json.NewDecoder(bytes.NewReader(trimmed))
	dec.DisallowUnknownFields()
	var patch RuntimeConfigPatch
	if err := dec.Decode(&patch); err != nil {
		return RuntimeConfig{}, fmt.Errorf("%w: %v", chat.ErrInvalidInput, err)
	}
	if err := dec.Decode(&struct{}{}); err != io.EOF {
		return RuntimeConfig{}, fmt.Errorf("%w: unexpected trailing json content", chat.ErrInvalidInput)
	}

	m.applyMu.Lock()
	defer m.applyMu.Unlock()

	m.mu.RLock()
	next := cloneRuntimeConfig(m.cfg)
	m.mu.RUnlock()

	var (
		filterChanged        bool
		publishFilterChanged bool
		emotesChanged        bool
		mediaChanged         bool
		platformsChanged     bool
	)

	if patch.Filter != nil {
		if patch.Filter.BlockedUsers != nil {
			next.Filter.BlockedUsers = normalizeStrings(*patch.Filter.BlockedUsers)
			filterChanged = true
		}
		if patch.Filter.BlockedWords != nil {
			next.Filter.BlockedWords = normalizeStrings(*patch.Filter.BlockedWords)
			filterChanged = true
		}
		if patch.Filter.BlockedRegex != nil {
			next.Filter.BlockedRegex = normalizeRegexes(*patch.Filter.BlockedRegex)
			filterChanged = true
		}
	}

	if patch.PubSub != nil && patch.PubSub.PublishFilter != nil {
		pf := patch.PubSub.PublishFilter
		if pf.Events != nil {
			next.PubSub.PublishFilter.Events = normalizeStrings(*pf.Events)
			publishFilterChanged = true
		}
		if pf.Users != nil {
			next.PubSub.PublishFilter.Users = normalizeStrings(*pf.Users)
			publishFilterChanged = true
		}
		if pf.Platforms != nil {
			next.PubSub.PublishFilter.Platforms = normalizeStrings(*pf.Platforms)
			publishFilterChanged = true
		}
	}

	if patch.Emotes != nil {
		if patch.Emotes.Enabled != nil {
			next.Emotes.Enabled = *patch.Emotes.Enabled
			emotesChanged = true
		}
		if patch.Emotes.TTL != nil {
			next.Emotes.TTL = strings.TrimSpace(*patch.Emotes.TTL)
			emotesChanged = true
		}
	}

	if patch.Media != nil {
		if patch.Media.Enabled != nil {
			next.Media.Enabled = *patch.Media.Enabled
			mediaChanged = true
		}
		if patch.Media.MaxBytes != nil {
			next.Media.MaxBytes = *patch.Media.MaxBytes
			mediaChanged = true
		}
	}

	if patch.Platforms != nil {
		if patch.Platforms.Twitch != nil {
			if patch.Platforms.Twitch.Enabled != nil {
				next.Platforms.Twitch.Enabled = *patch.Platforms.Twitch.Enabled
				platformsChanged = true
			}
			if patch.Platforms.Twitch.Username != nil {
				next.Platforms.Twitch.Username = strings.TrimSpace(*patch.Platforms.Twitch.Username)
				platformsChanged = true
			}
		}
		if patch.Platforms.YouTube != nil {
			if patch.Platforms.YouTube.Enabled != nil {
				next.Platforms.YouTube.Enabled = *patch.Platforms.YouTube.Enabled
				platformsChanged = true
			}
			if patch.Platforms.YouTube.UseOfficialAPI != nil {
				next.Platforms.YouTube.UseOfficialAPI = *patch.Platforms.YouTube.UseOfficialAPI
				platformsChanged = true
			}
			if patch.Platforms.YouTube.PollInterval != nil {
				next.Platforms.YouTube.PollInterval = strings.TrimSpace(*patch.Platforms.YouTube.PollInterval)
				platformsChanged = true
			}
		}
		if patch.Platforms.Kick != nil {
			if patch.Platforms.Kick.Enabled != nil {
				next.Platforms.Kick.Enabled = *patch.Platforms.Kick.Enabled
				platformsChanged = true
			}
			if patch.Platforms.Kick.PusherURL != nil {
				next.Platforms.Kick.PusherURL = strings.TrimSpace(*patch.Platforms.Kick.PusherURL)
				platformsChanged = true
			}
		}
	}

	var policy *chat.IngressPolicy
	if filterChanged {
		var err error
		policy, err = chat.NewIngressPolicy(next.Filter.BlockedUsers, next.Filter.BlockedWords, next.Filter.BlockedRegex)
		if err != nil {
			return RuntimeConfig{}, fmt.Errorf("%w: %v", chat.ErrInvalidInput, err)
		}
	}

	var emotesTTL time.Duration
	if emotesChanged {
		var err error
		emotesTTL, err = time.ParseDuration(next.Emotes.TTL)
		if err != nil || emotesTTL <= 0 {
			return RuntimeConfig{}, fmt.Errorf("%w: emotes.ttl must be a positive duration", chat.ErrInvalidInput)
		}
		next.Emotes.TTL = emotesTTL.String()
	}

	if mediaChanged {
		if next.Media.MaxBytes <= 0 || next.Media.MaxBytes > maxMediaMaxBytes {
			return RuntimeConfig{}, fmt.Errorf("%w: media.max_bytes must be between 1 and %d", chat.ErrInvalidInput, maxMediaMaxBytes)
		}
	}

	if patch.Platforms != nil {
		if patch.Platforms.YouTube != nil && patch.Platforms.YouTube.PollInterval != nil {
			poll, err := time.ParseDuration(next.Platforms.YouTube.PollInterval)
			if err != nil || poll < minYouTubePoll {
				return RuntimeConfig{}, fmt.Errorf("%w: platforms.youtube.poll_interval must be at least %s", chat.ErrInvalidInput, minYouTubePoll)
			}
			next.Platforms.YouTube.PollInterval = poll.String()
		}

		if patch.Platforms.Kick != nil && patch.Platforms.Kick.PusherURL != nil {
			if rawURL := next.Platforms.Kick.PusherURL; rawURL != "" {
				u, err := url.Parse(rawURL)
				if err != nil || (u.Scheme != "ws" && u.Scheme != "wss") || u.Host == "" {
					return RuntimeConfig{}, fmt.Errorf("%w: platforms.kick.pusher_url must be empty or a valid ws/wss URL", chat.ErrInvalidInput)
				}
			}
		}
	}

	m.mu.Lock()
	m.cfg = next
	snap := cloneRuntimeConfig(m.cfg)
	m.mu.Unlock()

	if filterChanged && m.hooks.OnFilter != nil {
		m.hooks.OnFilter(policy)
	}
	if publishFilterChanged && m.hooks.OnPublishFilter != nil {
		m.hooks.OnPublishFilter(toChatFilter(snap.PubSub.PublishFilter))
	}
	if emotesChanged && m.hooks.OnEmotes != nil {
		m.hooks.OnEmotes(EmotesConfig{
			Enabled: snap.Emotes.Enabled,
			TTL:     emotesTTL,
		})
	}
	if mediaChanged && m.hooks.OnMedia != nil {
		m.hooks.OnMedia(snap.Media)
	}
	if platformsChanged && m.hooks.OnPlatforms != nil {
		m.hooks.OnPlatforms(snap.Platforms)
	}

	return snap, nil
}

func cloneRuntimeConfig(in RuntimeConfig) RuntimeConfig {
	out := in
	out.Filter.BlockedUsers = nonNilClone(in.Filter.BlockedUsers)
	out.Filter.BlockedWords = nonNilClone(in.Filter.BlockedWords)
	out.Filter.BlockedRegex = nonNilClone(in.Filter.BlockedRegex)
	out.PubSub.PublishFilter.Events = nonNilClone(in.PubSub.PublishFilter.Events)
	out.PubSub.PublishFilter.Users = nonNilClone(in.PubSub.PublishFilter.Users)
	out.PubSub.PublishFilter.Platforms = nonNilClone(in.PubSub.PublishFilter.Platforms)
	return out
}

func nonNilClone(in []string) []string {
	if len(in) == 0 {
		return []string{}
	}
	return slices.Clone(in)
}

func normalizeStrings(in []string) []string {
	out := make([]string, 0, len(in))
	for _, s := range in {
		if trimmed := strings.TrimSpace(s); trimmed != "" {
			out = append(out, trimmed)
		}
	}
	return out
}

func normalizeRegexes(in []string) []string {
	out := make([]string, 0, len(in))
	for _, raw := range in {
		if raw != "" {
			out = append(out, raw)
		}
	}
	return out
}

func toChatFilter(pf RuntimePublishFilterConfig) chat.Filter {
	out := chat.Filter{
		Users: slices.Clone(pf.Users),
	}
	if len(pf.Events) > 0 {
		out.Events = make([]chat.EventType, len(pf.Events))
		for i, e := range pf.Events {
			out.Events[i] = chat.EventType(e)
		}
	}
	if len(pf.Platforms) > 0 {
		out.Platforms = make([]chat.Platform, len(pf.Platforms))
		for i, p := range pf.Platforms {
			out.Platforms[i] = chat.Platform(p)
		}
	}
	return out
}
