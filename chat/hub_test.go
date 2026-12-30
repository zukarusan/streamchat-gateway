package chat

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

type stubAdapter struct {
	platform Platform
	msgs     []Message
	sent     []string
}

func (s *stubAdapter) Platform() Platform { return s.platform }

func (s *stubAdapter) Run(ctx context.Context, out chan<- Message) error {
	for _, m := range s.msgs {
		select {
		case out <- m:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	<-ctx.Done()
	return ctx.Err()
}

func (s *stubAdapter) Send(_ context.Context, channel, text string) error {
	s.sent = append(s.sent, channel+":"+text)
	return nil
}

func TestHubQueryAndWindow(t *testing.T) {
	h := NewHub(Options{HistorySize: 3})
	now := time.Now().UTC()

	h.Publish(Message{ID: "1", Platform: PlatformTwitch, Username: "alice", Text: "old", Timestamp: now.Add(-10 * time.Minute)})
	h.Publish(Message{ID: "2", Platform: PlatformYouTube, Username: "bob", Text: "mid", Timestamp: now.Add(-2 * time.Minute)})
	h.Publish(Message{ID: "3", Platform: PlatformKick, Username: "cara", Text: "new1", Timestamp: now.Add(-10 * time.Second)})
	h.Publish(Message{ID: "4", Platform: PlatformTwitch, Username: "dave", Text: "new2", Timestamp: now})

	// Ring buffer capacity 3 dropped ID "1".
	got := h.LatestN(2, Filter{})
	if len(got) != 2 || got[0].ID != "3" || got[1].ID != "4" {
		t.Fatalf("LatestN(2) = %+v, want IDs [3, 4]", got)
	}

	win := h.Since(time.Minute, Filter{})
	if len(win) != 2 || win[0].ID != "3" || win[1].ID != "4" {
		t.Fatalf("Since(1m) = %+v, want IDs [3, 4]", win)
	}

	byPlat := h.LatestN(10, Filter{Platforms: []Platform{PlatformKick}})
	if len(byPlat) != 1 || byPlat[0].ID != "3" {
		t.Fatalf("platform filter = %+v, want ID [3]", byPlat)
	}
}

func TestHubTimeRange(t *testing.T) {
	h := NewHub(Options{HistorySize: 10})
	base := time.Date(2026, 12, 30, 0, 0, 0, 0, time.UTC)

	h.Publish(Message{ID: "before", Platform: PlatformTwitch, Username: "a", Text: "x", Timestamp: base.Add(-time.Second)})
	h.Publish(Message{ID: "start", Platform: PlatformTwitch, Username: "a", Text: "x", Timestamp: base})
	h.Publish(Message{ID: "mid", Platform: PlatformKick, Username: "b", Text: "x", Timestamp: base.Add(30 * time.Second)})
	h.Publish(Message{ID: "end", Platform: PlatformYouTube, Username: "c", Text: "x", Timestamp: base.Add(time.Minute)})
	h.Publish(Message{ID: "after", Platform: PlatformTwitch, Username: "d", Text: "x", Timestamp: base.Add(time.Minute + time.Second)})

	got := h.Between(base, base.Add(time.Minute), Filter{})
	if len(got) != 3 || got[0].ID != "start" || got[1].ID != "mid" || got[2].ID != "end" {
		t.Fatalf("Between(00:00, 00:01) = %+v, want [start, mid, end]", got)
	}

	limited := h.QueryRange(2, base, base.Add(time.Minute), Filter{})
	if len(limited) != 2 || limited[0].ID != "mid" || limited[1].ID != "end" {
		t.Fatalf("QueryRange(limit=2) = %+v, want [mid, end]", limited)
	}

	if invalid := h.Between(base.Add(time.Minute), base, Filter{}); len(invalid) != 0 {
		t.Fatalf("expected empty on from > to, got %+v", invalid)
	}
}

func TestHubIngressAndSelectivePubSub(t *testing.T) {
	policy, err := NewIngressPolicy([]string{"spammer"}, []string{"scam"}, []string{`(?i)badlink\.xyz`})
	if err != nil {
		t.Fatalf("NewIngressPolicy: %v", err)
	}
	h := NewHub(Options{
		IngressPolicy: policy,
		PublishFilter: Filter{Events: []EventType{EventSuperchat, EventSub}},
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	sub := h.Subscribe(ctx, Filter{Platforms: []Platform{PlatformYouTube}}, 4)

	// Blocked by ingress policy.
	if h.Publish(Message{ID: "b1", Platform: PlatformYouTube, Username: "spammer", Text: "hi", Event: EventSuperchat}) {
		t.Fatal("expected blocked user to be rejected")
	}
	if h.Publish(Message{ID: "b2", Platform: PlatformYouTube, Username: "ok", Text: "visit badlink.xyz", Event: EventSuperchat}) {
		t.Fatal("expected regex match to be rejected")
	}

	// Stored in history, but excluded from pub/sub by PublishFilter (normal chat).
	h.Publish(Message{ID: "c1", Platform: PlatformYouTube, Username: "ok", Text: "hello", Event: EventChat})
	// Matches PublishFilter, excluded by subscriber platform filter.
	h.Publish(Message{ID: "s1", Platform: PlatformTwitch, Username: "ok", Text: "subbed", Event: EventSub})
	// Matches both PublishFilter and subscriber filter.
	h.Publish(Message{ID: "s2", Platform: PlatformYouTube, Username: "vip", Text: "$50", Event: EventSuperchat})

	if len(h.LatestN(10, Filter{})) != 3 {
		t.Fatalf("expected 3 non-blocked messages in history, got %d", len(h.LatestN(10, Filter{})))
	}

	select {
	case m := <-sub:
		if m.ID != "s2" {
			t.Fatalf("got sub message %q, want s2", m.ID)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for filtered pub/sub message")
	}
}

func TestHubStartAndAdminSend(t *testing.T) {
	h := NewHub(Options{})
	tw := &stubAdapter{
		platform: PlatformTwitch,
		msgs:     []Message{{ID: "t1", Platform: PlatformTwitch, Channel: "demo", Username: "u1", Text: "yo"}},
	}
	h.Register(tw)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		h.Start(ctx)
		close(done)
	}()

	deadline := time.Now().Add(time.Second)
	for len(h.LatestN(1, Filter{})) == 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if got := h.LatestN(1, Filter{}); len(got) != 1 || got[0].ID != "t1" {
		t.Fatalf("expected aggregated message t1, got %+v", got)
	}

	if err := h.Send(ctx, PlatformTwitch, "demo", "admin hi"); err != nil {
		t.Fatalf("Send twitch: %v", err)
	}
	if len(tw.sent) != 1 || tw.sent[0] != "demo:admin hi" {
		t.Fatalf("sent = %+v", tw.sent)
	}
	if err := h.Send(ctx, PlatformKick, "demo", "hi"); !errors.Is(err, ErrUnknownPlatform) {
		t.Fatalf("expected ErrUnknownPlatform, got %v", err)
	}
	if err := h.Send(ctx, PlatformTwitch, "", "hi"); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("expected ErrInvalidInput, got %v", err)
	}

	cancel()
	<-done
}

func TestHubRuntimeFilterAndPublishFilterSwap(t *testing.T) {
	initialPolicy, err := NewIngressPolicy([]string{"spammer"}, nil, nil)
	if err != nil {
		t.Fatalf("NewIngressPolicy: %v", err)
	}
	h := NewHub(Options{
		HistorySize:   20,
		IngressPolicy: initialPolicy,
		PublishFilter: Filter{Events: []EventType{EventSuperchat}},
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	sub := h.Subscribe(ctx, Filter{}, 16)

	nextPolicy, err := NewIngressPolicy([]string{"troll"}, []string{"banword"}, nil)
	if err != nil {
		t.Fatalf("NewIngressPolicy next: %v", err)
	}
	h.SetIngressPolicy(nextPolicy)
	h.SetPublishFilter(Filter{Events: []EventType{EventChat}})

	if got := h.PublishFilter(); len(got.Events) != 1 || got.Events[0] != EventChat {
		t.Fatalf("PublishFilter() = %+v, want [chat]", got)
	}

	if h.Publish(Message{ID: "r1", Platform: PlatformTwitch, Username: "troll", Text: "hi", Event: EventChat}) {
		t.Fatal("expected troll to be blocked by updated policy")
	}
	if h.Publish(Message{ID: "r2", Platform: PlatformTwitch, Username: "ok", Text: "say banword", Event: EventChat}) {
		t.Fatal("expected banword to be blocked by updated policy")
	}
	if !h.Publish(Message{ID: "a1", Platform: PlatformTwitch, Username: "spammer", Text: "super", Event: EventSuperchat}) {
		t.Fatal("expected previously blocked user to be allowed after policy swap")
	}
	if !h.Publish(Message{ID: "a2", Platform: PlatformTwitch, Username: "alice", Text: "hello", Event: EventChat}) {
		t.Fatal("expected chat message to be accepted")
	}

	select {
	case m := <-sub:
		if m.ID != "a2" {
			t.Fatalf("got pub/sub message %q, want a2", m.ID)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for chat message after publish filter swap")
	}

	// Concurrent swap + publish race check.
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for i := 0; i < 50; i++ {
			h.Publish(Message{ID: "c", Platform: PlatformTwitch, Username: "alice", Text: "ok", Event: EventChat})
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; i < 20; i++ {
			h.SetIngressPolicy(nextPolicy)
			h.SetPublishFilter(Filter{Events: []EventType{EventChat}})
			_ = h.PublishFilter()
		}
	}()
	wg.Wait()
}

type stubStore struct {
	mu          sync.Mutex
	msgs        []Message
	recs        map[string]Recording
	failQueries bool
}

func (s *stubStore) AppendMessage(m Message) {
	s.mu.Lock()
	s.msgs = append(s.msgs, m)
	s.mu.Unlock()
}

func (s *stubStore) QueryBefore(beforeID string, limit int, f Filter) ([]Message, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.failQueries {
		return nil, errors.New("store unavailable")
	}
	end := len(s.msgs)
	if beforeID != "" {
		found := false
		for i := len(s.msgs) - 1; i >= 0; i-- {
			if s.msgs[i].ID == beforeID {
				end = i
				found = true
				break
			}
		}
		if !found {
			return nil, nil
		}
	}
	var rev []Message
	for i := end - 1; i >= 0; i-- {
		if !f.Matches(s.msgs[i]) {
			continue
		}
		rev = append(rev, s.msgs[i])
		if limit > 0 && len(rev) >= limit {
			break
		}
	}
	for i, j := 0, len(rev)-1; i < j; i, j = i+1, j-1 {
		rev[i], rev[j] = rev[j], rev[i]
	}
	return rev, nil
}

func (s *stubStore) QueryRange(from, to time.Time, f Filter) ([]Message, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.failQueries {
		return nil, errors.New("store unavailable")
	}
	var out []Message
	for _, m := range s.msgs {
		if !from.IsZero() && m.Timestamp.Before(from) {
			continue
		}
		if !to.IsZero() && m.Timestamp.After(to) {
			continue
		}
		if f.Matches(m) {
			out = append(out, m)
		}
	}
	return out, nil
}

func (s *stubStore) SaveRecording(rec Recording) {
	s.mu.Lock()
	if s.recs == nil {
		s.recs = make(map[string]Recording)
	}
	s.recs[rec.ID] = rec
	s.mu.Unlock()
}

func (s *stubStore) GetRecording(id string) (Recording, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	rec, ok := s.recs[id]
	return rec, ok, nil
}

func (s *stubStore) Close() error { return nil }

func TestHubQueryBeforeMemoryAndStoreFallback(t *testing.T) {
	// Pure memory ring buffer pagination.
	memHub := NewHub(Options{HistorySize: 5})
	base := time.Date(2026, 12, 30, 1, 0, 0, 0, time.UTC)
	for i, id := range []string{"m1", "m2", "m3", "m4"} {
		memHub.Publish(Message{
			ID:        id,
			Platform:  PlatformTwitch,
			Username:  "u",
			Text:      id,
			Timestamp: base.Add(time.Duration(i) * time.Second),
		})
	}
	p1 := memHub.QueryBefore("", 2, Filter{})
	if len(p1) != 2 || p1[0].ID != "m3" || p1[1].ID != "m4" {
		t.Fatalf("memory page 1 = %+v, want [m3, m4]", p1)
	}
	p2 := memHub.QueryBefore("m3", 2, Filter{})
	if len(p2) != 2 || p2[0].ID != "m1" || p2[1].ID != "m2" {
		t.Fatalf("memory page 2 = %+v, want [m1, m2]", p2)
	}
	if empty := memHub.QueryBefore("m1", 2, Filter{}); len(empty) != 0 {
		t.Fatalf("expected empty after oldest, got %+v", empty)
	}

	// Store-backed Hub: ring buffer size 2 holds [m3, m4], store holds [m1..m4].
	store := &stubStore{}
	h := NewHub(Options{HistorySize: 2, Store: store})
	for i, id := range []string{"m1", "m2", "m3", "m4"} {
		h.Publish(Message{
			ID:        id,
			Platform:  PlatformTwitch,
			Username:  "u",
			Text:      id,
			Timestamp: base.Add(time.Duration(i) * time.Second),
		})
	}

	older := h.QueryBefore("m3", 2, Filter{})
	if len(older) != 2 || older[0].ID != "m1" || older[1].ID != "m2" {
		t.Fatalf("store QueryBefore = %+v, want [m1, m2]", older)
	}

	// Between spanning older than ring buffer delegates to store.
	span := h.Between(base, base.Add(3*time.Second), Filter{})
	if len(span) != 4 || span[0].ID != "m1" || span[3].ID != "m4" {
		t.Fatalf("store Between = %+v, want [m1..m4]", span)
	}

	// Store failure falls back cleanly to ring buffer.
	store.failQueries = true
	fb := h.QueryBefore("", 2, Filter{})
	if len(fb) != 2 || fb[0].ID != "m3" || fb[1].ID != "m4" {
		t.Fatalf("fallback QueryBefore = %+v, want [m3, m4]", fb)
	}

	// Recording persisted to store is retrievable even when absent from memory map.
	store.SaveRecording(Recording{ID: "persisted-rec", Done: true, Messages: []Message{{ID: "m1"}}})
	rec, ok := h.GetRecording("persisted-rec")
	if !ok || !rec.Done || len(rec.Messages) != 1 || rec.Messages[0].ID != "m1" {
		t.Fatalf("GetRecording store fallback = %+v, ok=%v", rec, ok)
	}
}
