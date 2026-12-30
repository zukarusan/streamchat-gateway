package chat

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"
)

type reportingAdapter struct {
	stubAdapter
	cb func(ServiceStatus)
}

func (r *reportingAdapter) SetStatusCallback(fn func(ServiceStatus)) {
	r.cb = fn
}

func TestMessageVisibilityHelpers(t *testing.T) {
	var zero Message
	if !zero.IsPublic() || !zero.IsPrivate() {
		t.Fatalf("nil Visibility must default both public and private to true")
	}
	pubOnly := Message{Visibility: &Visibility{Public: true, Private: false}}
	if !pubOnly.IsPublic() || pubOnly.IsPrivate() {
		t.Fatalf("unexpected visibility for pubOnly: public=%v private=%v", pubOnly.IsPublic(), pubOnly.IsPrivate())
	}
	privOnly := Message{Visibility: &Visibility{Public: false, Private: true}}
	if privOnly.IsPublic() || !privOnly.IsPrivate() {
		t.Fatalf("unexpected visibility for privOnly: public=%v private=%v", privOnly.IsPublic(), privOnly.IsPrivate())
	}
}

func TestHubServiceStatusAndViewers(t *testing.T) {
	h := NewHub(Options{})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	sub := h.Subscribe(ctx, Filter{Events: []EventType{EventStateChanged}}, 8)

	// Optional StatusReporter is wired on Register without breaking Adapter.
	ra := &reportingAdapter{stubAdapter: stubAdapter{platform: PlatformTwitch}}
	h.Register(ra)
	if ra.cb == nil {
		t.Fatal("expected StatusReporter callback to be set on Register")
	}

	ra.cb(ServiceStatus{
		TypeID: "twitch", InstanceID: "main", Name: "Twitch",
		Enabled: true, ConnectionState: StateConnected,
		Viewers: 42, ViewersCounterEnabled: true, Followers: 100,
	})
	h.SetServiceStatus(ServiceStatus{
		TypeID: "youtube", InstanceID: "alt", Name: "YouTube",
		Enabled: true, ConnectionState: StateWaitingForLive,
		Viewers: -1, ViewersCounterEnabled: true, Followers: -1,
	})
	h.SetServiceStatus(ServiceStatus{
		TypeID: "kick", InstanceID: "k1", Name: "Kick",
		Enabled: false, ConnectionState: StateNotConnected,
		Viewers: 500, ViewersCounterEnabled: true, Followers: 10,
	})
	h.SetServiceStatus(ServiceStatus{
		TypeID: "twitch", InstanceID: "nocount", Name: "Twitch2",
		Enabled: true, ConnectionState: StateConnected,
		Viewers: 99, ViewersCounterEnabled: false, Followers: 0,
	})
	// Repeat identical status; must not emit another event.
	h.SetServiceStatus(ServiceStatus{
		TypeID: "twitch", InstanceID: "nocount", Name: "Twitch2",
		Enabled: true, ConnectionState: StateConnected,
		Viewers: 99, ViewersCounterEnabled: false, Followers: 0,
	})

	snap := h.State()
	if snap.Viewers != 42 {
		t.Fatalf("State().Viewers = %d, want 42", snap.Viewers)
	}
	if len(snap.Services) != 4 {
		t.Fatalf("len(State().Services) = %d, want 4", len(snap.Services))
	}
	if snap.Services[0].TypeID != "kick" || snap.Services[1].InstanceID != "main" ||
		snap.Services[2].InstanceID != "nocount" || snap.Services[3].TypeID != "youtube" {
		t.Fatalf("unexpected service order: %+v", snap.Services)
	}

	// Exactly 4 state_changed events (5th was identical and deduplicated).
	for i := 0; i < 4; i++ {
		select {
		case ev := <-sub:
			if ev.Event != EventStateChanged {
				t.Fatalf("got event %q, want %q", ev.Event, EventStateChanged)
			}
		case <-time.After(time.Second):
			t.Fatalf("timed out waiting for state_changed event %d", i)
		}
	}
	select {
	case extra := <-sub:
		t.Fatalf("unexpected duplicate state_changed event: %+v", extra)
	default:
	}
}

func TestHubIngestLocalLifecycle(t *testing.T) {
	h := NewHub(Options{HistorySize: 2})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	sub := h.Subscribe(ctx, Filter{}, 16)

	ts1 := time.Date(2026, 12, 30, 1, 0, 0, 0, time.UTC)
	res := h.IngestLocal([]Message{
		{ID: "m1", Platform: PlatformTwitch, Channel: "c", Username: "alice", Text: "first", Timestamp: ts1},
		{ID: "m1", Platform: PlatformTwitch, Channel: "c", Username: "alice", Text: "dup"},
		{ID: "ghost", Platform: PlatformTwitch, Channel: "c", MarkedAsDeleted: true},
	})
	if !slices.Equal(res.Added, []string{"m1"}) || !slices.Equal(res.Ignored, []string{"m1", "ghost"}) {
		t.Fatalf("unexpected initial ingest result: %+v", res)
	}

	// Edit existing message (omit timestamp -> preserve ts1) and soft-delete check.
	editRes := h.IngestLocal([]Message{
		{ID: "m1", Platform: PlatformTwitch, Channel: "c", Text: "first edited", Edited: true, Color: "#ff0000"},
	})
	if !slices.Equal(editRes.Updated, []string{"m1"}) {
		t.Fatalf("unexpected edit result: %+v", editRes)
	}
	got := h.LatestN(1, Filter{})
	if len(got) != 1 || got[0].Text != "first edited" || !got[0].Edited || !got[0].Timestamp.Equal(ts1) || got[0].Color != "#ff0000" {
		t.Fatalf("unexpected edited message in history: %+v", got)
	}

	// Soft-delete marks in-place and repeat soft-delete is ignored.
	delRes := h.IngestLocal([]Message{
		{ID: "m1", MarkedAsDeleted: true},
		{ID: "m1", MarkedAsDeleted: true},
	})
	if !slices.Equal(delRes.Updated, []string{"m1"}) || !slices.Equal(delRes.Ignored, []string{"m1"}) {
		t.Fatalf("unexpected soft-delete result: %+v", delRes)
	}
	got = h.LatestN(1, Filter{})
	if len(got) != 1 || !got[0].MarkedAsDeleted {
		t.Fatalf("expected m1 marked as deleted in-place, got %+v", got)
	}

	// Fill ring buffer and trigger eviction of m1.
	evictRes := h.IngestLocal([]Message{
		{ID: "m2", Platform: PlatformKick, Channel: "c", Username: "bob", Text: "second"},
		{ID: "m3", Platform: PlatformYouTube, Channel: "c", Username: "cara", Text: "third"},
	})
	if !slices.Equal(evictRes.Added, []string{"m2", "m3"}) || !slices.Equal(evictRes.Removed, []string{"m1"}) {
		t.Fatalf("unexpected eviction result: %+v", evictRes)
	}

	// Verify emitted lifecycle event sequence.
	wantEvents := []EventType{
		EventChat,
		EventMessageChanged,
		EventMessageChanged,
		EventChat,
		EventMessageRemoved,
		EventChat,
	}
	for i, want := range wantEvents {
		select {
		case ev := <-sub:
			if ev.Event != want {
				t.Fatalf("event[%d] = %q, want %q (msg=%+v)", i, ev.Event, want, ev)
			}
		case <-time.After(time.Second):
			t.Fatalf("timed out waiting for event[%d]=%q", i, want)
		}
	}
}

func TestHubStateAndIngestConcurrent(t *testing.T) {
	h := NewHub(Options{HistorySize: 16})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	_ = h.Subscribe(ctx, Filter{}, 32)

	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(2)
		go func(id int) {
			defer wg.Done()
			for j := 0; j < 25; j++ {
				h.SetServiceStatus(ServiceStatus{
					TypeID:                "twitch",
					InstanceID:            fmt.Sprintf("i%d", id%2),
					Name:                  "Twitch",
					Enabled:               true,
					ConnectionState:       StateConnected,
					Viewers:               j,
					ViewersCounterEnabled: true,
					Followers:             -1,
				})
				_ = h.State()
			}
		}(i)
		go func(id int) {
			defer wg.Done()
			for j := 0; j < 25; j++ {
				h.IngestLocal([]Message{{
					ID:       fmt.Sprintf("m-%d-%d", id, j),
					Platform: PlatformTwitch,
					Channel:  "c",
					Username: "u",
					Text:     "hi",
				}})
			}
		}(i)
	}
	wg.Wait()
}
