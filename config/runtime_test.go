package config

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/zukarusan/streamchat-gateway/chat"
)

func testStartupConfig() Config {
	return Config{
		Server: ServerConfig{
			HTTPAddr:   ":18080",
			GRPCAddr:   ":19090",
			AdminToken: "super-secret-admin-token",
		},
		Hub: HubConfig{
			HistorySize: 2000,
		},
		Filter: FilterConfig{
			BlockedUsers: []string{"nightbot"},
			BlockedWords: []string{"spam"},
			BlockedRegex: []string{`^bad`},
		},
		PubSub: PubSubConfig{
			PublishFilter: chat.Filter{
				Events:    []chat.EventType{chat.EventSuperchat},
				Users:     []string{"vip"},
				Platforms: []chat.Platform{chat.PlatformTwitch},
			},
		},
		Emotes: EmotesConfig{
			Enabled: false,
			TTL:     time.Hour,
		},
		Media: MediaConfig{
			Enabled:  false,
			MaxBytes: 5 << 20,
			Secret:   "super-secret-media-hmac",
		},
		Platforms: PlatformConfig{
			Twitch: TwitchConfig{
				Enabled:    true,
				Username:   "botname",
				OAuthToken: "oauth:super-secret-twitch",
			},
			YouTube: YouTubeConfig{
				Enabled:        false,
				UseOfficialAPI: false,
				PollInterval:   3 * time.Second,
				APIKey:         "super-secret-yt-key",
				OAuthToken:     "super-secret-yt-oauth",
			},
			Kick: KickConfig{
				Enabled:         false,
				PusherURL:       "",
				UserAccessToken: "super-secret-kick-token",
			},
		},
	}
}

func TestRuntimeConfigSnapshotContainsNoSecrets(t *testing.T) {
	mgr := NewRuntimeConfigManager(testStartupConfig(), RuntimeConfigHooks{})
	snap := mgr.Snapshot()

	raw, err := json.Marshal(snap)
	if err != nil {
		t.Fatalf("json.Marshal(Snapshot): %v", err)
	}
	s := string(raw)
	for _, secret := range []string{
		"super-secret-admin-token",
		"super-secret-media-hmac",
		"oauth:super-secret-twitch",
		"super-secret-yt-key",
		"super-secret-yt-oauth",
		"super-secret-kick-token",
		"admin_token",
		"oauth_token",
		"api_key",
		"user_access_token",
		"media_proxy_secret",
	} {
		if strings.Contains(s, secret) {
			t.Fatalf("snapshot leaked %q in %s", secret, s)
		}
	}

	if snap.RestartRequired.HTTPAddr != ":18080" || snap.RestartRequired.GRPCAddr != ":19090" || snap.RestartRequired.HistorySize != 2000 || snap.RestartRequired.StorageDriver != "memory" {
		t.Fatalf("unexpected restart_required: %+v", snap.RestartRequired)
	}
	if snap.Emotes.TTL != "1h0m0s" || snap.Platforms.YouTube.PollInterval != "3s" {
		t.Fatalf("unexpected durations: emotes=%q yt=%q", snap.Emotes.TTL, snap.Platforms.YouTube.PollInterval)
	}
}

func TestRuntimeConfigPartialPatchAndHooks(t *testing.T) {
	var (
		gotPolicy        *chat.IngressPolicy
		gotPublishFilter chat.Filter
		gotEmotes        EmotesConfig
		gotMedia         RuntimeMediaConfig
		gotPlatforms     RuntimePlatformsConfig
		hookCalls        int
	)
	mgr := NewRuntimeConfigManager(testStartupConfig(), RuntimeConfigHooks{
		OnFilter: func(p *chat.IngressPolicy) {
			gotPolicy = p
			hookCalls++
		},
		OnPublishFilter: func(f chat.Filter) {
			gotPublishFilter = f
			hookCalls++
		},
		OnEmotes: func(ec EmotesConfig) {
			gotEmotes = ec
			hookCalls++
		},
		OnMedia: func(mc RuntimeMediaConfig) {
			gotMedia = mc
			hookCalls++
		},
		OnPlatforms: func(pc RuntimePlatformsConfig) {
			gotPlatforms = pc
			hookCalls++
		},
	})

	// Patch only filter.blocked_users and media.enabled; other fields remain untouched.
	patch := `{
		"filter": {"blocked_users": ["  alice ", "", "bob"]},
		"media": {"enabled": true}
	}`
	snap, err := mgr.Apply([]byte(patch))
	if err != nil {
		t.Fatalf("Apply partial patch: %v", err)
	}
	if hookCalls != 2 || gotPolicy == nil || !gotMedia.Enabled {
		t.Fatalf("unexpected hooks: calls=%d policy=%v media=%+v", hookCalls, gotPolicy, gotMedia)
	}
	if len(snap.Filter.BlockedUsers) != 2 || snap.Filter.BlockedUsers[0] != "alice" || snap.Filter.BlockedUsers[1] != "bob" {
		t.Fatalf("blocked_users not normalized: %+v", snap.Filter.BlockedUsers)
	}
	if len(snap.Filter.BlockedWords) != 1 || snap.Filter.BlockedWords[0] != "spam" {
		t.Fatalf("unpatched blocked_words changed: %+v", snap.Filter.BlockedWords)
	}
	if snap.Media.MaxBytes != 5<<20 || !snap.Media.Enabled {
		t.Fatalf("media = %+v", snap.Media)
	}
	if gotPolicy.Allow(chat.Message{Username: "alice", Text: "hi"}) {
		t.Fatal("expected updated policy to block alice")
	}

	// Patch pubsub, emotes, and platforms.
	patch2 := `{
		"pubsub": {"publish_filter": {"events": ["chat", ""], "platforms": ["youtube"]}},
		"emotes": {"enabled": true, "ttl": "30m"},
		"platforms": {
			"twitch": {"username": "newbot"},
			"youtube": {"use_official_api": true, "poll_interval": "1500ms"},
			"kick": {"enabled": true, "pusher_url": "wss://ws.example.com/app/key"}
		}
	}`
	snap2, err := mgr.Apply([]byte(patch2))
	if err != nil {
		t.Fatalf("Apply second patch: %v", err)
	}
	if hookCalls != 5 {
		t.Fatalf("expected 5 total hook calls, got %d", hookCalls)
	}
	if len(gotPublishFilter.Events) != 1 || gotPublishFilter.Events[0] != chat.EventChat || len(gotPublishFilter.Platforms) != 1 || gotPublishFilter.Platforms[0] != chat.PlatformYouTube {
		t.Fatalf("unexpected publish filter hook: %+v", gotPublishFilter)
	}
	if !gotEmotes.Enabled || gotEmotes.TTL != 30*time.Minute || snap2.Emotes.TTL != "30m0s" {
		t.Fatalf("unexpected emotes: hook=%+v snap=%+v", gotEmotes, snap2.Emotes)
	}
	if !gotPlatforms.YouTube.UseOfficialAPI || gotPlatforms.Twitch.Username != "newbot" || gotPlatforms.Kick.PusherURL != "wss://ws.example.com/app/key" {
		t.Fatalf("unexpected platforms hook: %+v", gotPlatforms)
	}

	if yt := mgr.YouTubeRuntime(); !yt.UseOfficialAPI || yt.PollInterval != 1500*time.Millisecond {
		t.Fatalf("YouTubeRuntime() = %+v", yt)
	}
	if tw := mgr.TwitchRuntime(); tw.Username != "newbot" || !tw.Enabled {
		t.Fatalf("TwitchRuntime() = %+v", tw)
	}
	if kc := mgr.KickRuntime(); !kc.Enabled || kc.PusherURL != "wss://ws.example.com/app/key" {
		t.Fatalf("KickRuntime() = %+v", kc)
	}
	if em := mgr.EmotesRuntime(); !em.Enabled || em.TTL != 30*time.Minute {
		t.Fatalf("EmotesRuntime() = %+v", em)
	}
	if mc := mgr.MediaRuntime(); !mc.Enabled || mc.MaxBytes != 5<<20 {
		t.Fatalf("MediaRuntime() = %+v", mc)
	}
}

func TestRuntimeConfigValidationRejectionsDoNotMutate(t *testing.T) {
	hookCalled := false
	mgr := NewRuntimeConfigManager(testStartupConfig(), RuntimeConfigHooks{
		OnFilter:        func(*chat.IngressPolicy) { hookCalled = true },
		OnPublishFilter: func(chat.Filter) { hookCalled = true },
		OnEmotes:        func(EmotesConfig) { hookCalled = true },
		OnMedia:         func(RuntimeMediaConfig) { hookCalled = true },
		OnPlatforms:     func(RuntimePlatformsConfig) { hookCalled = true },
	})
	before := mgr.Snapshot()

	invalidCases := []struct {
		name string
		body string
	}{
		{"empty", ""},
		{"null", "null"},
		{"array", "[]"},
		{"trailing json", `{"media":{"enabled":true}}{}`},
		{"unknown key", `{"unknown_field": true}`},
		{"secret admin_token", `{"admin_token": "x"}`},
		{"secret media_proxy_secret", `{"media_proxy_secret": "x"}`},
		{"secret twitch oauth_token", `{"platforms":{"twitch":{"oauth_token":"x"}}}`},
		{"secret youtube api_key", `{"platforms":{"youtube":{"api_key":"x"}}}`},
		{"secret kick user_access_token", `{"platforms":{"kick":{"user_access_token":"x"}}}`},
		{"restart_required", `{"restart_required":{"http_addr":":9999"}}`},
		{"invalid regex", `{"filter":{"blocked_users":["temp"],"blocked_regex":["[unclosed"]}}`},
		{"emotes invalid ttl", `{"emotes":{"ttl":"not-a-duration"}}`},
		{"emotes zero ttl", `{"emotes":{"ttl":"0s"}}`},
		{"emotes negative ttl", `{"emotes":{"ttl":"-5m"}}`},
		{"media zero max_bytes", `{"media":{"max_bytes":0}}`},
		{"media oversized max_bytes", `{"media":{"max_bytes":52428801}}`},
		{"youtube poll_interval too fast", `{"platforms":{"youtube":{"poll_interval":"499ms"}}}`},
		{"youtube poll_interval invalid", `{"platforms":{"youtube":{"poll_interval":"bad"}}}`},
		{"kick bad pusher_url scheme", `{"platforms":{"kick":{"pusher_url":"https://example.com"}}}`},
		{"kick empty host pusher_url", `{"platforms":{"kick":{"pusher_url":"wss://"}}}`},
		{"kick userinfo pusher_url", `{"platforms":{"kick":{"pusher_url":"wss://user:pass@ws.example.com/ws"}}}`},
		{"kick loopback pusher_url", `{"platforms":{"kick":{"pusher_url":"ws://127.0.0.1/ws"}}}`},
		{"kick metadata pusher_url", `{"platforms":{"kick":{"pusher_url":"wss://169.254.169.254/ws"}}}`},
	}

	for _, tc := range invalidCases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := mgr.Apply([]byte(tc.body)); !errors.Is(err, chat.ErrInvalidInput) {
				t.Fatalf("Apply(%s) err = %v, want ErrInvalidInput", tc.name, err)
			}
			if hookCalled {
				t.Fatalf("hook should not fire on failed Apply(%s)", tc.name)
			}
			after := mgr.Snapshot()
			rawBefore, _ := json.Marshal(before)
			rawAfter, _ := json.Marshal(after)
			if string(rawBefore) != string(rawAfter) {
				t.Fatalf("state mutated after failed Apply(%s): before=%s after=%s", tc.name, rawBefore, rawAfter)
			}
		})
	}
}
