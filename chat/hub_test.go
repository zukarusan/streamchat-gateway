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
