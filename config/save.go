package config

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
)

// Save atomically persists the current non-secret runtime configuration and startup
// static platform target lists as YAML to the configured path.
func (m *RuntimeConfigManager) Save() (string, error) {
	m.applyMu.Lock()
	defer m.applyMu.Unlock()

	m.mu.RLock()
	rawPath := m.configPath
	snap := cloneRuntimeConfig(m.cfg)
	storageCfg := m.storage
	twChannels := slices.Clone(m.twitchChannels)
	ytVideos := slices.Clone(m.youtubeVideoIDs)
	ytChats := slices.Clone(m.youtubeLiveChatIDs)
	kickRooms := slices.Clone(m.kickChatroomIDs)
	m.mu.RUnlock()

	trimmed := strings.TrimSpace(rawPath)
	if trimmed == "" {
		return "", ErrNoConfigPath
	}
	target := filepath.Clean(trimmed)

	fileMode := os.FileMode(0o600)
	info, err := os.Lstat(target)
	switch {
	case err == nil:
		if info.Mode()&os.ModeSymlink != 0 {
			return "", ErrConfigReadOnly
		}
		if info.IsDir() {
			return "", fmt.Errorf("config path %s is a directory", target)
		}
		perm := info.Mode().Perm()
		if perm&0o222 == 0 {
			return "", ErrConfigReadOnly
		}
		fileMode = perm
	case errors.Is(err, os.ErrNotExist):
		dir := filepath.Dir(target)
		dirInfo, dirErr := os.Stat(dir)
		if dirErr != nil {
			if isReadOnlyErr(dirErr) {
				return "", ErrConfigReadOnly
			}
			return "", fmt.Errorf("stat config dir %s: %w", dir, dirErr)
		}
		if !dirInfo.IsDir() {
			return "", fmt.Errorf("config parent %s is not a directory", dir)
		}
	default:
		if isReadOnlyErr(err) {
			return "", ErrConfigReadOnly
		}
		return "", fmt.Errorf("stat config %s: %w", target, err)
	}

	data := marshalNonSecretYAML(snap, storageCfg, twChannels, ytVideos, ytChats, kickRooms)
	if err := writeAtomicFile(target, data, fileMode); err != nil {
		return "", err
	}
	return target, nil
}

func writeAtomicFile(target string, data []byte, mode os.FileMode) error {
	dir := filepath.Dir(target)
	f, err := os.CreateTemp(dir, ".streamchat-config-*.tmp")
	if err != nil {
		if isReadOnlyErr(err) {
			return ErrConfigReadOnly
		}
		return fmt.Errorf("create temp config in %s: %w", dir, err)
	}
	tmpName := f.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpName)
		}
	}()

	if _, err := f.Write(data); err != nil {
		_ = f.Close()
		if isReadOnlyErr(err) {
			return ErrConfigReadOnly
		}
		return fmt.Errorf("write temp config: %w", err)
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		if isReadOnlyErr(err) {
			return ErrConfigReadOnly
		}
		return fmt.Errorf("sync temp config: %w", err)
	}
	if err := f.Close(); err != nil {
		if isReadOnlyErr(err) {
			return ErrConfigReadOnly
		}
		return fmt.Errorf("close temp config: %w", err)
	}
	if err := os.Chmod(tmpName, mode); err != nil {
		if isReadOnlyErr(err) {
			return ErrConfigReadOnly
		}
		return fmt.Errorf("chmod temp config: %w", err)
	}
	if err := os.Rename(tmpName, target); err != nil {
		if isReadOnlyErr(err) {
			return ErrConfigReadOnly
		}
		return fmt.Errorf("rename temp config to %s: %w", target, err)
	}
	cleanup = false
	return nil
}

func isReadOnlyErr(err error) bool {
	return errors.Is(err, os.ErrPermission) || isReadOnlyOS(err)
}

func marshalNonSecretYAML(snap RuntimeConfig, storageCfg StorageConfig, twChannels, ytVideos, ytChats, kickRooms []string) []byte {
	var b strings.Builder

	b.WriteString("server:\n")
	writeYAMLKV(&b, 2, "http_addr", quoteYAMLString(snap.RestartRequired.HTTPAddr))
	writeYAMLKV(&b, 2, "grpc_addr", quoteYAMLString(snap.RestartRequired.GRPCAddr))

	b.WriteString("\nhub:\n")
	writeYAMLKV(&b, 2, "history_size", strconv.Itoa(snap.RestartRequired.HistorySize))

	b.WriteString("\nstorage:\n")
	writeYAMLKV(&b, 2, "driver", quoteYAMLString(storageCfg.Driver))
	b.WriteString("  sqlite:\n")
	writeYAMLKV(&b, 4, "path", quoteYAMLString(storageCfg.SQLite.Path))
	writeYAMLKV(&b, 4, "wal_mode", strconv.FormatBool(storageCfg.SQLite.WALMode))
	writeYAMLKV(&b, 4, "retention_days", strconv.Itoa(storageCfg.SQLite.RetentionDays))

	b.WriteString("\nfilter:\n")
	writeYAMLStringList(&b, 2, "blocked_users", snap.Filter.BlockedUsers)
	writeYAMLStringList(&b, 2, "blocked_words", snap.Filter.BlockedWords)
	writeYAMLStringList(&b, 2, "blocked_regex", snap.Filter.BlockedRegex)

	b.WriteString("\npubsub:\n")
	b.WriteString("  publish_filter:\n")
	writeYAMLStringList(&b, 4, "events", snap.PubSub.PublishFilter.Events)
	writeYAMLStringList(&b, 4, "users", snap.PubSub.PublishFilter.Users)
	writeYAMLStringList(&b, 4, "platforms", snap.PubSub.PublishFilter.Platforms)

	b.WriteString("\nemotes:\n")
	writeYAMLKV(&b, 2, "enabled", strconv.FormatBool(snap.Emotes.Enabled))
	writeYAMLKV(&b, 2, "ttl", quoteYAMLString(snap.Emotes.TTL))

	b.WriteString("\nmedia:\n")
	writeYAMLKV(&b, 2, "enabled", strconv.FormatBool(snap.Media.Enabled))
	writeYAMLKV(&b, 2, "max_bytes", strconv.FormatInt(snap.Media.MaxBytes, 10))

	b.WriteString("\nplatforms:\n")
	b.WriteString("  twitch:\n")
	writeYAMLKV(&b, 4, "enabled", strconv.FormatBool(snap.Platforms.Twitch.Enabled))
	writeYAMLStringList(&b, 4, "channels", twChannels)
	writeYAMLKV(&b, 4, "username", quoteYAMLString(snap.Platforms.Twitch.Username))

	b.WriteString("  youtube:\n")
	writeYAMLKV(&b, 4, "enabled", strconv.FormatBool(snap.Platforms.YouTube.Enabled))
	writeYAMLKV(&b, 4, "use_official_api", strconv.FormatBool(snap.Platforms.YouTube.UseOfficialAPI))
	writeYAMLStringList(&b, 4, "video_ids", ytVideos)
	writeYAMLStringList(&b, 4, "live_chat_ids", ytChats)
	writeYAMLKV(&b, 4, "poll_interval", quoteYAMLString(snap.Platforms.YouTube.PollInterval))

	b.WriteString("  kick:\n")
	writeYAMLKV(&b, 4, "enabled", strconv.FormatBool(snap.Platforms.Kick.Enabled))
	writeYAMLStringList(&b, 4, "chatroom_ids", kickRooms)
	writeYAMLKV(&b, 4, "pusher_url", quoteYAMLString(snap.Platforms.Kick.PusherURL))

	return []byte(b.String())
}

func writeYAMLKV(b *strings.Builder, indent int, key, rawVal string) {
	writeIndent(b, indent)
	b.WriteString(key)
	b.WriteString(": ")
	b.WriteString(rawVal)
	b.WriteByte('\n')
}

func writeYAMLStringList(b *strings.Builder, indent int, key string, items []string) {
	writeIndent(b, indent)
	b.WriteString(key)
	if len(items) == 0 {
		b.WriteString(": []\n")
		return
	}
	b.WriteString(":\n")
	for _, item := range items {
		writeIndent(b, indent+2)
		b.WriteString("- ")
		b.WriteString(quoteYAMLString(item))
		b.WriteByte('\n')
	}
}

func writeIndent(b *strings.Builder, indent int) {
	for range indent {
		b.WriteByte(' ')
	}
}

func quoteYAMLString(s string) string {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	_ = enc.Encode(s)
	return strings.TrimSuffix(buf.String(), "\n")
}
