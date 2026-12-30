package emote

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	ProviderBTTV = "bttv"
	ProviderFFZ  = "ffz"
	Provider7TV  = "7tv"

	DefaultBTTVURL = "https://api.betterttv.net/3/cached/emotes/global"
	DefaultFFZURL  = "https://api.frankerfacez.com/v1/set/global"
	Default7TVURL  = "https://7tv.io/v3/emote-sets/global"
	DefaultTTL     = time.Hour

	defaultHTTPTimeout = 10 * time.Second
	maxCatalogBytes    = 10 << 20 // 10 MiB
)

type Emote struct {
	Code     string `json:"code"`
	URL      string `json:"url"`
	Provider string `json:"provider"`
}

type Option func(*Store)

func WithTTL(d time.Duration) Option {
	return func(s *Store) {
		if d > 0 {
			s.ttl = d
		}
	}
}

func WithHTTPClient(c *http.Client) Option {
	return func(s *Store) {
		if c != nil {
			s.client = c
		}
	}
}

func WithBaseURLs(bttv, ffz, sevenTV string) Option {
	return func(s *Store) {
		if bttv != "" {
			s.bttvURL = bttv
		}
		if ffz != "" {
			s.ffzURL = ffz
		}
		if sevenTV != "" {
			s.sevenTVURL = sevenTV
		}
	}
}

func WithClock(now func() time.Time) Option {
	return func(s *Store) {
		if now != nil {
			s.now = now
		}
	}
}

type Store struct {
	mu         sync.RWMutex
	ttl        time.Duration
	expiresAt  time.Time
	emotes     map[string]Emote
	client     *http.Client
	now        func() time.Time
	bttvURL    string
	ffzURL     string
	sevenTVURL string
}

func NewStore(opts ...Option) *Store {
	s := &Store{
		ttl:        DefaultTTL,
		emotes:     make(map[string]Emote),
		client:     &http.Client{Timeout: defaultHTTPTimeout},
		now:        time.Now,
		bttvURL:    DefaultBTTVURL,
		ffzURL:     DefaultFFZURL,
		sevenTVURL: Default7TVURL,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(s)
		}
	}
	return s
}

// SetTTL updates the cache expiration duration for subsequent refreshes.
func (s *Store) SetTTL(ttl time.Duration) {
	if ttl <= 0 {
		return
	}
	s.mu.Lock()
	s.ttl = ttl
	s.mu.Unlock()
}

// RefreshGlobal fetches global emote catalogs from BTTV, FFZ, and 7TV.
// Fetches are best-effort: one failing provider does not prevent others from updating.
// When the cache has not expired, RefreshGlobal returns nil without hitting the network.
func (s *Store) RefreshGlobal(ctx context.Context) error {
	s.mu.RLock()
	fresh := s.ttl > 0 && len(s.emotes) > 0 && s.now().Before(s.expiresAt)
	s.mu.RUnlock()
	if fresh {
		return nil
	}

	type providerResult struct {
		name   string
		emotes []Emote
		err    error
	}

	results := []providerResult{
		{name: ProviderBTTV},
		{name: ProviderFFZ},
		{name: Provider7TV},
	}
	results[0].emotes, results[0].err = s.fetchBTTV(ctx)
	results[1].emotes, results[1].err = s.fetchFFZ(ctx)
	results[2].emotes, results[2].err = s.fetch7TV(ctx)

	succeeded := make(map[string]bool, len(results))
	var errs []error
	for _, r := range results {
		if r.err != nil {
			errs = append(errs, fmt.Errorf("%s: %w", r.name, r.err))
			continue
		}
		succeeded[r.name] = true
	}

	if len(succeeded) > 0 {
		s.mu.Lock()
		next := make(map[string]Emote, len(s.emotes))
		for code, em := range s.emotes {
			if !succeeded[em.Provider] {
				next[code] = em
			}
		}
		for _, r := range results {
			if !succeeded[r.name] {
				continue
			}
			for _, em := range r.emotes {
				next[em.Code] = em
			}
		}
		s.emotes = next
		s.expiresAt = s.now().Add(s.ttl)
		s.mu.Unlock()
	}

	return errors.Join(errs...)
}

func (s *Store) Lookup(code string) (Emote, bool) {
	s.mu.RLock()
	em, ok := s.emotes[code]
	s.mu.RUnlock()
	return em, ok
}

// ResolveText returns deduplicated emote matches in order of first appearance
// across whitespace-delimited tokens in text.
func (s *Store) ResolveText(text string) []Emote {
	tokens := strings.Fields(text)
	if len(tokens) == 0 {
		return nil
	}

	s.mu.RLock()
	defer s.mu.RUnlock()

	if len(s.emotes) == 0 {
		return nil
	}

	var out []Emote
	var seen map[string]struct{}
	for _, tok := range tokens {
		em, ok := s.emotes[tok]
		if !ok {
			continue
		}
		if seen == nil {
			seen = make(map[string]struct{})
		}
		if _, dup := seen[em.Code]; dup {
			continue
		}
		seen[em.Code] = struct{}{}
		out = append(out, em)
	}
	return out
}

func (s *Store) fetchJSON(ctx context.Context, endpoint string, dst any) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return err
	}
	resp, err := s.client.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("unexpected status %d", resp.StatusCode)
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, maxCatalogBytes)).Decode(dst); err != nil {
		return fmt.Errorf("decode response: %w", err)
	}
	return nil
}

type bttvEmote struct {
	ID   string `json:"id"`
	Code string `json:"code"`
}

func (s *Store) fetchBTTV(ctx context.Context) ([]Emote, error) {
	var raw []bttvEmote
	if err := s.fetchJSON(ctx, s.bttvURL, &raw); err != nil {
		return nil, err
	}
	out := make([]Emote, 0, len(raw))
	for _, e := range raw {
		if e.ID == "" || e.Code == "" {
			continue
		}
		out = append(out, Emote{
			Code:     e.Code,
			URL:      fmt.Sprintf("https://cdn.betterttv.net/emote/%s/2x", e.ID),
			Provider: ProviderBTTV,
		})
	}
	return out, nil
}

type ffzResponse struct {
	DefaultSets []int `json:"default_sets"`
	Sets        map[string]struct {
		Emoticons []struct {
			Name string            `json:"name"`
			URLs map[string]string `json:"urls"`
		} `json:"emoticons"`
	} `json:"sets"`
}

func (s *Store) fetchFFZ(ctx context.Context) ([]Emote, error) {
	var raw ffzResponse
	if err := s.fetchJSON(ctx, s.ffzURL, &raw); err != nil {
		return nil, err
	}

	var setIDs []string
	if len(raw.DefaultSets) > 0 {
		setIDs = make([]string, 0, len(raw.DefaultSets))
		for _, id := range raw.DefaultSets {
			setIDs = append(setIDs, strconv.Itoa(id))
		}
	} else {
		setIDs = make([]string, 0, len(raw.Sets))
		for id := range raw.Sets {
			setIDs = append(setIDs, id)
		}
	}

	var out []Emote
	for _, id := range setIDs {
		set, ok := raw.Sets[id]
		if !ok {
			continue
		}
		for _, e := range set.Emoticons {
			u := pickFFZURL(e.URLs)
			if e.Name == "" || u == "" {
				continue
			}
			out = append(out, Emote{
				Code:     e.Name,
				URL:      u,
				Provider: ProviderFFZ,
			})
		}
	}
	return out, nil
}

func pickFFZURL(urls map[string]string) string {
	for _, size := range []string{"2", "1", "4"} {
		if u := normalizeURL(urls[size]); u != "" {
			return u
		}
	}
	for _, u := range urls {
		if norm := normalizeURL(u); norm != "" {
			return norm
		}
	}
	return ""
}

type sevenTVResponse struct {
	Emotes []struct {
		ID   string `json:"id"`
		Name string `json:"name"`
		Data struct {
			Host struct {
				URL   string `json:"url"`
				Files []struct {
					Name string `json:"name"`
				} `json:"files"`
			} `json:"host"`
		} `json:"data"`
	} `json:"emotes"`
}

func (s *Store) fetch7TV(ctx context.Context) ([]Emote, error) {
	var raw sevenTVResponse
	if err := s.fetchJSON(ctx, s.sevenTVURL, &raw); err != nil {
		return nil, err
	}
	out := make([]Emote, 0, len(raw.Emotes))
	for _, e := range raw.Emotes {
		if e.Name == "" {
			continue
		}
		var u string
		if hostURL := normalizeURL(e.Data.Host.URL); hostURL != "" {
			fileName := pick7TVFile(e.Data.Host.Files)
			u = strings.TrimRight(hostURL, "/") + "/" + fileName
		} else if e.ID != "" {
			u = fmt.Sprintf("https://cdn.7tv.app/emote/%s/2x.webp", e.ID)
		}
		if u == "" {
			continue
		}
		out = append(out, Emote{
			Code:     e.Name,
			URL:      u,
			Provider: Provider7TV,
		})
	}
	return out, nil
}

func pick7TVFile(files []struct {
	Name string `json:"name"`
}) string {
	for _, pref := range []string{"2x.webp", "2x.png", "1x.webp"} {
		for _, f := range files {
			if f.Name == pref {
				return f.Name
			}
		}
	}
	for _, f := range files {
		if f.Name != "" {
			return f.Name
		}
	}
	return "2x.webp"
}

func normalizeURL(raw string) string {
	if strings.HasPrefix(raw, "//") {
		return "https:" + raw
	}
	return raw
}
