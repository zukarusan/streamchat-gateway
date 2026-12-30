package chat

import (
	"fmt"
	"regexp"
	"strings"
)

// Filter selects messages for queries and realtime pub/sub subscriptions.
// Empty fields match all values.
type Filter struct {
	Platforms []Platform  `mapstructure:"platforms" json:"platforms,omitempty"`
	Channels  []string    `mapstructure:"channels" json:"channels,omitempty"`
	Events    []EventType `mapstructure:"events" json:"events,omitempty"`
	Users     []string    `mapstructure:"users" json:"users,omitempty"`
	Contains  string      `mapstructure:"contains" json:"contains,omitempty"`
}

func (f Filter) IsZero() bool {
	return len(f.Platforms) == 0 && len(f.Channels) == 0 &&
		len(f.Events) == 0 && len(f.Users) == 0 && f.Contains == ""
}

func (f Filter) Matches(m Message) bool {
	if len(f.Platforms) > 0 && !containsFoldPlatform(f.Platforms, m.Platform) {
		return false
	}
	if len(f.Channels) > 0 && !containsFold(f.Channels, m.Channel) {
		return false
	}
	if len(f.Events) > 0 && !containsFoldEvent(f.Events, m.Event) {
		return false
	}
	if len(f.Users) > 0 && !containsFold(f.Users, m.Username) {
		return false
	}
	if f.Contains != "" && !strings.Contains(strings.ToLower(m.Text), strings.ToLower(f.Contains)) {
		return false
	}
	return true
}

// IngressPolicy filters incoming chats within our ecosystem before storage and fan-out.
type IngressPolicy struct {
	blockedUsers map[string]struct{}
	blockedWords []string
	blockedRegex []*regexp.Regexp
}

func NewIngressPolicy(users, words, patterns []string) (*IngressPolicy, error) {
	p := &IngressPolicy{
		blockedUsers: make(map[string]struct{}, len(users)),
		blockedWords: make([]string, 0, len(words)),
		blockedRegex: make([]*regexp.Regexp, 0, len(patterns)),
	}
	for _, u := range users {
		if s := strings.ToLower(strings.TrimSpace(u)); s != "" {
			p.blockedUsers[s] = struct{}{}
		}
	}
	for _, w := range words {
		if s := strings.ToLower(strings.TrimSpace(w)); s != "" {
			p.blockedWords = append(p.blockedWords, s)
		}
	}
	for _, raw := range patterns {
		if raw == "" {
			continue
		}
		re, err := regexp.Compile(raw)
		if err != nil {
			return nil, fmt.Errorf("invalid filter regex %q: %w", raw, err)
		}
		p.blockedRegex = append(p.blockedRegex, re)
	}
	return p, nil
}

func (p *IngressPolicy) Allow(m Message) bool {
	if p == nil {
		return true
	}
	if _, blocked := p.blockedUsers[strings.ToLower(m.Username)]; blocked {
		return false
	}
	lower := strings.ToLower(m.Text)
	for _, w := range p.blockedWords {
		if strings.Contains(lower, w) {
			return false
		}
	}
	for _, re := range p.blockedRegex {
		if re.MatchString(m.Text) {
			return false
		}
	}
	return true
}

func containsFold(list []string, target string) bool {
	for _, v := range list {
		if strings.EqualFold(v, target) {
			return true
		}
	}
	return false
}

func containsFoldPlatform(list []Platform, target Platform) bool {
	for _, v := range list {
		if strings.EqualFold(string(v), string(target)) {
			return true
		}
	}
	return false
}

func containsFoldEvent(list []EventType, target EventType) bool {
	for _, v := range list {
		if strings.EqualFold(string(v), string(target)) {
			return true
		}
	}
	return false
}
