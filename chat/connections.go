package chat

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const DefaultMaxConnections = 50

var (
	ErrConnectionExists   = errors.New("connection already exists")
	ErrConnectionNotFound = errors.New("connection not found")
	ErrStaticConnection   = errors.New("static connection cannot be removed at runtime")
	ErrTooManyConnections = errors.New("maximum runtime connections reached")

	youtubeIDRe         = regexp.MustCompile(`^[A-Za-z0-9_-]{11}$`)
	youtubeLiveChatIDRe = regexp.MustCompile(`^[A-Za-z0-9_=-]{1,128}$`)
	twitchLoginRe       = regexp.MustCompile(`^[a-z0-9_]{1,25}$`)
	kickIDRe            = regexp.MustCompile(`^[0-9]+$`)
	kickSlugRe          = regexp.MustCompile(`^[a-z0-9_-]{1,64}$`)
)

// AdapterFactory constructs a single-target platform adapter scoped to ctx.
type AdapterFactory func(ctx context.Context, platform Platform, target string) (Adapter, error)

// ConnectionInfo describes a static (config-seeded) or runtime stream connection.
type ConnectionInfo struct {
	ID        string    `json:"id"`
	Platform  Platform  `json:"platform"`
	Target    string    `json:"target"`
	Source    string    `json:"source"` // "static" | "runtime"
	State     string    `json:"state"`  // "connecting" | "connected" | "waiting_for_live" | "not_connected" | "error"
	StartedAt time.Time `json:"started_at"`
	Error     string    `json:"error,omitempty"`
}

// ConnectionExistsError lets transports return the existing ID on 409 / AlreadyExists.
type ConnectionExistsError struct {
	ID string
}

func (e *ConnectionExistsError) Error() string { return "connection already exists: " + e.ID }
func (e *ConnectionExistsError) Unwrap() error { return ErrConnectionExists }

// ConnOption configures a ConnectionManager.
type ConnOption func(*ConnectionManager)

// WithMaxConnections overrides DefaultMaxConnections for concurrent runtime connections.
func WithMaxConnections(n int) ConnOption {
	return func(m *ConnectionManager) {
		if n > 0 {
			m.maxConns = n
		}
	}
}

// WithYouTubeLiveChatIDs allows opaque YouTube liveChatId targets when use_official_api is enabled.
func WithYouTubeLiveChatIDs(enabled bool) ConnOption {
	return func(m *ConnectionManager) {
		m.ytLiveChatIDs.Store(enabled)
	}
}

// WithKickResolver configures an optional resolver for Kick channel slugs/URLs to numeric chatroom IDs.
func WithKickResolver(fn func(ctx context.Context, slug string) (string, error)) ConnOption {
	return func(m *ConnectionManager) {
		m.kickResolver = fn
	}
}

// SetYouTubeLiveChatIDs updates whether runtime YouTube targets expect opaque liveChatIds.
func (m *ConnectionManager) SetYouTubeLiveChatIDs(enabled bool) {
	m.ytLiveChatIDs.Store(enabled)
}

type connEntry struct {
	info   ConnectionInfo
	cancel context.CancelFunc
	done   chan struct{}
}

// ConnectionManager tracks static connections and manages runtime stream adapters
// without mutating Hub's per-platform send adapters.
type ConnectionManager struct {
	baseCtx       context.Context
	hub           *Hub
	factory       AdapterFactory
	kickResolver  func(ctx context.Context, slug string) (string, error)
	maxConns      int
	ytLiveChatIDs atomic.Bool

	// shortcut: in-memory runtime connections (capped at maxConns) are lost on restart; declare persistent streams in config.yaml or back with storage.
	mu           sync.Mutex
	conns        map[string]*connEntry
	runtimeCount int
	wg           sync.WaitGroup
}

func NewConnectionManager(baseCtx context.Context, hub *Hub, factory AdapterFactory, opts ...ConnOption) *ConnectionManager {
	if baseCtx == nil {
		baseCtx = context.Background()
	}
	m := &ConnectionManager{
		baseCtx:  baseCtx,
		hub:      hub,
		factory:  factory,
		maxConns: DefaultMaxConnections,
		conns:    make(map[string]*connEntry),
	}
	for _, opt := range opts {
		if opt != nil {
			opt(m)
		}
	}
	return m
}

// RegisterStatic records a config-seeded connection as read-only ("static").
// Opaque targets (such as YouTube official API liveChatIds) are preserved verbatim if normalization fails.
func (m *ConnectionManager) RegisterStatic(platform Platform, rawTarget string) ConnectionInfo {
	target, err := NormalizeTarget(platform, rawTarget)
	if err != nil {
		target = strings.TrimSpace(rawTarget)
	}
	id := string(platform) + ":" + target

	m.mu.Lock()
	defer m.mu.Unlock()
	if existing, ok := m.conns[id]; ok {
		return existing.info
	}
	info := ConnectionInfo{
		ID:        id,
		Platform:  platform,
		Target:    target,
		Source:    "static",
		State:     string(StateConnecting),
		StartedAt: time.Now().UTC(),
	}
	m.conns[id] = &connEntry{info: info}
	return info
}

// Add validates, reserves a slot, constructs, and starts a runtime adapter derived from baseCtx.
func (m *ConnectionManager) Add(platform Platform, rawTarget string) (ConnectionInfo, error) {
	var (
		target string
		err    error
	)
	if platform == PlatformYouTube && m.ytLiveChatIDs.Load() {
		target = strings.TrimSpace(rawTarget)
		if !youtubeLiveChatIDRe.MatchString(target) {
			return ConnectionInfo{}, fmt.Errorf("%w: invalid youtube liveChatId %q", ErrInvalidInput, rawTarget)
		}
	} else {
		target, err = NormalizeTarget(platform, rawTarget)
		if err != nil {
			if platform != PlatformKick {
				return ConnectionInfo{}, err
			}
			slug, ok := ParseKickSlug(rawTarget)
			if !ok || m.kickResolver == nil {
				return ConnectionInfo{}, err
			}
			if m.factory == nil {
				return ConnectionInfo{}, fmt.Errorf("%w: %s", ErrUnknownPlatform, platform)
			}
			resolveCtx, resolveCancel := context.WithTimeout(m.baseCtx, 10*time.Second)
			resolved, resolveErr := m.kickResolver(resolveCtx, slug)
			resolveCancel()
			if resolveErr != nil {
				return ConnectionInfo{}, resolveErr
			}
			target, err = normalizeKickTarget(strings.TrimSpace(resolved))
			if err != nil {
				return ConnectionInfo{}, err
			}
		}
	}
	if m.factory == nil {
		return ConnectionInfo{}, fmt.Errorf("%w: %s", ErrUnknownPlatform, platform)
	}

	id := string(platform) + ":" + target

	m.mu.Lock()
	if existing, ok := m.conns[id]; ok {
		existingID := existing.info.ID
		m.mu.Unlock()
		return ConnectionInfo{}, &ConnectionExistsError{ID: existingID}
	}
	if m.runtimeCount >= m.maxConns {
		m.mu.Unlock()
		return ConnectionInfo{}, ErrTooManyConnections
	}

	connCtx, cancel := context.WithCancel(m.baseCtx)
	entry := &connEntry{
		info: ConnectionInfo{
			ID:        id,
			Platform:  platform,
			Target:    target,
			Source:    "runtime",
			State:     string(StateConnecting),
			StartedAt: time.Now().UTC(),
		},
		cancel: cancel,
		done:   make(chan struct{}),
	}
	m.conns[id] = entry
	m.runtimeCount++
	snap := entry.info
	m.mu.Unlock()

	adp, err := m.factory(connCtx, platform, target)
	if err != nil {
		cancel()
		m.mu.Lock()
		if m.conns[id] == entry {
			delete(m.conns, id)
			m.runtimeCount--
		}
		m.mu.Unlock()
		close(entry.done)
		return ConnectionInfo{}, err
	}

	if sr, ok := adp.(StatusReporter); ok {
		sr.SetStatusCallback(func(s ServiceStatus) {
			m.mu.Lock()
			if m.conns[id] == entry {
				if s.ConnectionState != "" {
					entry.info.State = string(s.ConnectionState)
				}
				if s.Detail != "" {
					entry.info.Error = s.Detail
				} else if s.ConnectionState == StateConnected {
					entry.info.Error = ""
				}
			}
			m.mu.Unlock()
		})
	}

	m.mu.Lock()
	if m.conns[id] != entry {
		// Remove raced while factory was running; do not launch orphaned goroutines.
		m.mu.Unlock()
		cancel()
		close(entry.done)
		return snap, nil
	}
	m.wg.Add(1)
	m.mu.Unlock()

	go m.runEntry(connCtx, cancel, entry, adp)
	return snap, nil
}

func (m *ConnectionManager) runEntry(connCtx context.Context, cancel context.CancelFunc, entry *connEntry, adp Adapter) {
	defer m.wg.Done()
	defer close(entry.done)
	defer cancel()

	ch := make(chan Message, defaultIngressBuf)
	pumpDone := make(chan struct{})
	go func() {
		defer close(pumpDone)
		for msg := range ch {
			m.setConnectedIfConnecting(entry)
			if m.hub != nil {
				m.hub.Publish(msg)
			}
		}
	}()

	runErr := adp.Run(connCtx, ch)
	close(ch)
	<-pumpDone

	m.mu.Lock()
	if m.conns[entry.info.ID] == entry {
		if runErr != nil && !errors.Is(runErr, context.Canceled) {
			entry.info.State = "error"
			entry.info.Error = runErr.Error()
		} else {
			entry.info.State = string(StateNotConnected)
		}
	}
	m.mu.Unlock()
}

func (m *ConnectionManager) setConnectedIfConnecting(entry *connEntry) {
	m.mu.Lock()
	if entry.info.State == string(StateConnecting) {
		entry.info.State = string(StateConnected)
	}
	m.mu.Unlock()
}

// Remove cancels and waits for a runtime connection to exit.
// Static connections return ErrStaticConnection.
func (m *ConnectionManager) Remove(ctx context.Context, id string) error {
	m.mu.Lock()
	entry, ok := m.conns[id]
	if !ok {
		m.mu.Unlock()
		return ErrConnectionNotFound
	}
	if entry.info.Source == "static" {
		m.mu.Unlock()
		return ErrStaticConnection
	}
	delete(m.conns, id)
	m.runtimeCount--
	cancel := entry.cancel
	done := entry.done
	m.mu.Unlock()

	cancel()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// List returns a sorted value-copy snapshot of all static and runtime connections.
func (m *ConnectionManager) List() []ConnectionInfo {
	m.mu.Lock()
	out := make([]ConnectionInfo, 0, len(m.conns))
	for _, entry := range m.conns {
		out = append(out, entry.info)
	}
	m.mu.Unlock()
	slices.SortFunc(out, func(a, b ConnectionInfo) int {
		return cmp.Compare(a.ID, b.ID)
	})
	return out
}

// Wait blocks until all runtime adapter and pump goroutines have exited.
func (m *ConnectionManager) Wait() {
	m.wg.Wait()
}

// NormalizeTarget validates and normalizes a stream target into a canonical, slash-free string.
func NormalizeTarget(platform Platform, raw string) (string, error) {
	s := strings.TrimSpace(raw)
	if !platform.Valid() {
		return "", fmt.Errorf("%w: unsupported platform %q", ErrInvalidInput, platform)
	}
	if s == "" {
		return "", fmt.Errorf("%w: target is required", ErrInvalidInput)
	}

	switch platform {
	case PlatformYouTube:
		return normalizeYouTubeTarget(s)
	case PlatformTwitch:
		return normalizeTwitchTarget(s)
	case PlatformKick:
		return normalizeKickTarget(s)
	default:
		return "", fmt.Errorf("%w: unsupported platform %q", ErrInvalidInput, platform)
	}
}

func normalizeYouTubeTarget(s string) (string, error) {
	if youtubeIDRe.MatchString(s) {
		return s, nil
	}
	u, err := parseAllowedURL(s, "youtube.com", "www.youtube.com", "m.youtube.com", "music.youtube.com", "youtu.be")
	if err != nil {
		return "", fmt.Errorf("%w: invalid youtube target %q", ErrInvalidInput, s)
	}
	host := strings.ToLower(u.Hostname())
	trimmed := strings.Trim(u.Path, "/")
	if host == "youtu.be" {
		if youtubeIDRe.MatchString(trimmed) {
			return trimmed, nil
		}
		return "", fmt.Errorf("%w: invalid youtube video id in %q", ErrInvalidInput, s)
	}
	if strings.HasPrefix(trimmed, "@") {
		return "", fmt.Errorf("%w: youtube handle URLs are not supported", ErrInvalidInput)
	}
	if u.Path == "/watch" || u.Path == "/live_chat" {
		if id := u.Query().Get("v"); youtubeIDRe.MatchString(id) {
			return id, nil
		}
		return "", fmt.Errorf("%w: missing or invalid youtube video id in %q", ErrInvalidInput, s)
	}
	parts := strings.Split(trimmed, "/")
	if len(parts) == 2 && (parts[0] == "live" || parts[0] == "embed" || parts[0] == "shorts") && youtubeIDRe.MatchString(parts[1]) {
		return parts[1], nil
	}
	return "", fmt.Errorf("%w: invalid youtube target %q", ErrInvalidInput, s)
}

func normalizeTwitchTarget(s string) (string, error) {
	var candidate string
	if looksLikeAllowedURL(s, "twitch.tv", "www.twitch.tv", "m.twitch.tv") || strings.Contains(s, "://") {
		u, err := parseAllowedURL(s, "twitch.tv", "www.twitch.tv", "m.twitch.tv")
		if err != nil {
			return "", fmt.Errorf("%w: invalid twitch target %q", ErrInvalidInput, s)
		}
		parts := strings.Split(strings.Trim(u.Path, "/"), "/")
		switch {
		case len(parts) == 1 && parts[0] != "":
			candidate = parts[0]
		case len(parts) == 3 && strings.EqualFold(parts[0], "popout") && strings.EqualFold(parts[2], "chat"):
			candidate = parts[1]
		default:
			return "", fmt.Errorf("%w: invalid twitch target %q", ErrInvalidInput, s)
		}
	} else {
		candidate = strings.TrimPrefix(s, "#")
		if candidate == s {
			candidate = strings.TrimPrefix(s, "@")
		}
	}
	candidate = strings.ToLower(candidate)
	if !twitchLoginRe.MatchString(candidate) {
		return "", fmt.Errorf("%w: invalid twitch login %q", ErrInvalidInput, s)
	}
	return candidate, nil
}

func normalizeKickTarget(s string) (string, error) {
	if !kickIDRe.MatchString(s) {
		return "", fmt.Errorf("%w: kick target must be a numeric chatroom id", ErrInvalidInput)
	}
	n, err := strconv.ParseUint(s, 10, 64)
	if err != nil || n == 0 {
		return "", fmt.Errorf("%w: kick target must be a positive numeric chatroom id", ErrInvalidInput)
	}
	return strconv.FormatUint(n, 10), nil
}

// ParseKickSlug extracts and validates a lowercase Kick channel slug from a handle or kick.com URL.
func ParseKickSlug(raw string) (string, bool) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return "", false
	}
	var candidate string
	if looksLikeAllowedURL(s, "kick.com", "www.kick.com") || strings.Contains(s, "://") {
		u, err := parseAllowedURL(s, "kick.com", "www.kick.com")
		if err != nil {
			return "", false
		}
		if u.User != nil || u.Port() != "" || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" {
			return "", false
		}
		trimmed := strings.Trim(u.Path, "/")
		if trimmed == "" || strings.Contains(trimmed, "/") {
			return "", false
		}
		candidate = trimmed
	} else {
		candidate = strings.TrimPrefix(s, "@")
	}

	candidate = strings.ToLower(candidate)
	if !kickSlugRe.MatchString(candidate) || kickIDRe.MatchString(candidate) {
		return "", false
	}
	switch candidate {
	case "categories", "browse", "following", "search", "login", "terms":
		return "", false
	}
	return candidate, true
}

func looksLikeAllowedURL(raw string, hosts ...string) bool {
	lower := strings.ToLower(raw)
	for _, h := range hosts {
		if strings.HasPrefix(lower, h+"/") || strings.HasPrefix(lower, h+"?") || strings.HasPrefix(lower, h+":") {
			return true
		}
	}
	return false
}

func parseAllowedURL(raw string, hosts ...string) (*url.URL, error) {
	var u *url.URL
	var err error
	switch {
	case strings.Contains(raw, "://"):
		u, err = url.Parse(raw)
		if err != nil {
			return nil, err
		}
		scheme := strings.ToLower(u.Scheme)
		if scheme != "http" && scheme != "https" {
			return nil, errors.New("unsupported scheme")
		}
	case looksLikeAllowedURL(raw, hosts...):
		u, err = url.Parse("https://" + raw)
		if err != nil {
			return nil, err
		}
	default:
		return nil, errors.New("not an allowed url")
	}

	host := strings.ToLower(u.Hostname())
	if !slices.Contains(hosts, host) {
		return nil, errors.New("host not allowed")
	}
	return u, nil
}
