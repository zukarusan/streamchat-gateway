package chat

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"
)

func TestHubTimedRecordingAndPubEvent(t *testing.T) {
	// PublishFilter excludes EventChat, proving recordings still capture chat and still emit EventRecording.
	h := NewHub(Options{
		HistorySize:   10,
		PublishFilter: Filter{Events: []EventType{EventSuperchat}},
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	sub := h.Subscribe(ctx, Filter{Events: []EventType{EventRecording}}, 4)

	start := time.Now().UTC().Add(50 * time.Millisecond)
	rec, err := h.StartRecording(ctx, start, 200*time.Millisecond, Filter{Platforms: []Platform{PlatformTwitch}})
	if err != nil {
		t.Fatalf("StartRecording: %v", err)
	}
	if rec.Done {
		t.Fatal("expected recording to be active")
	}

	// Before start: ignored even if upstream timestamp falls inside window.
	h.Publish(Message{ID: "early", Platform: PlatformTwitch, Username: "a", Text: "too early", Timestamp: start.Add(10 * time.Millisecond)})

	time.Sleep(time.Until(start) + 15*time.Millisecond)

	// Wrong platform: ignored.
	h.Publish(Message{ID: "kick1", Platform: PlatformKick, Username: "b", Text: "wrong plat", Timestamp: start.Add(20 * time.Millisecond)})
	// Inside window + matching filter: captured.
	h.Publish(Message{ID: "ok1", Platform: PlatformTwitch, Username: "c", Text: "captured", Timestamp: start.Add(40 * time.Millisecond)})

	select {
	case ev := <-sub:
		if ev.Event != EventRecording || ev.ID != rec.ID || ev.Meta["count"] != "1" {
			t.Fatalf("unexpected recording event: %+v", ev)
		}
		var msgs []Message
		if err := json.Unmarshal([]byte(ev.Meta["messages_json"]), &msgs); err != nil || len(msgs) != 1 || msgs[0].ID != "ok1" {
			t.Fatalf("unexpected messages_json %q err=%v", ev.Meta["messages_json"], err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for EventRecording")
	}

	got, ok := h.GetRecording(rec.ID)
	if !ok || !got.Done || len(got.Messages) != 1 || got.Messages[0].ID != "ok1" {
		t.Fatalf("GetRecording = %+v, ok=%v", got, ok)
	}
}

func TestHubRecordingPastWindowCompletesImmediately(t *testing.T) {
	h := NewHub(Options{HistorySize: 10})
	base := time.Date(2026, 12, 30, 0, 0, 0, 0, time.UTC)
	h.Publish(Message{ID: "m1", Platform: PlatformYouTube, Username: "u", Text: "hi", Timestamp: base.Add(15 * time.Second)})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	sub := h.Subscribe(ctx, Filter{Events: []EventType{EventRecording}}, 4)

	rec, err := h.StartRecording(ctx, base, time.Minute, Filter{})
	if err != nil {
		t.Fatalf("StartRecording past: %v", err)
	}
	if !rec.Done || len(rec.Messages) != 1 || rec.Messages[0].ID != "m1" {
		t.Fatalf("unexpected past recording: %+v", rec)
	}

	select {
	case ev := <-sub:
		if ev.Event != EventRecording || ev.Meta["recording_id"] != rec.ID {
			t.Fatalf("unexpected event: %+v", ev)
		}
	case <-time.After(time.Second):
		t.Fatal("expected immediate recording event")
	}
}

func TestHubRecordingCapturesLaggedUpstreamTimestamp(t *testing.T) {
	h := NewHub(Options{HistorySize: 10})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	sub := h.Subscribe(ctx, Filter{Events: []EventType{EventRecording}}, 4)

	now := time.Now().UTC()
	rec, err := h.StartRecording(ctx, now, 500*time.Millisecond, Filter{Platforms: []Platform{PlatformYouTube}})
	if err != nil {
		t.Fatalf("StartRecording: %v", err)
	}
	if rec.Done {
		t.Fatal("expected recording to be active")
	}

	// Upstream timestamp is 3s before StartAt, but message arrives during the active recording window.
	h.Publish(Message{
		ID:        "yt-lag",
		Platform:  PlatformYouTube,
		Username:  "viewer",
		Text:      "delayed message",
		Timestamp: now.Add(-3 * time.Second),
	})

	got, ok := h.GetRecording(rec.ID)
	if !ok || len(got.Messages) != 1 || got.Messages[0].ID != "yt-lag" {
		t.Fatalf("expected active recording to capture lagged message, got %+v ok=%v", got, ok)
	}

	select {
	case ev := <-sub:
		if ev.Event != EventRecording || ev.Meta["count"] != "1" {
			t.Fatalf("unexpected recording event: %+v", ev)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for EventRecording")
	}
}

func TestHubRecordingDeduplicatesBackfilledID(t *testing.T) {
	h := NewHub(Options{HistorySize: 10})
	now := time.Now().UTC()

	h.Publish(Message{
		ID:        "dup-1",
		Platform:  PlatformYouTube,
		Username:  "viewer",
		Text:      "backfilled",
		Timestamp: now.Add(-100 * time.Millisecond),
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	rec, err := h.StartRecording(ctx, now.Add(-200*time.Millisecond), 500*time.Millisecond, Filter{})
	if err != nil {
		t.Fatalf("StartRecording: %v", err)
	}
	if len(rec.Messages) != 1 || rec.Messages[0].ID != "dup-1" {
		t.Fatalf("expected backfilled message dup-1, got %+v", rec.Messages)
	}

	// Same ID arriving again while recording is active must not duplicate.
	h.Publish(Message{
		ID:        "dup-1",
		Platform:  PlatformYouTube,
		Username:  "viewer",
		Text:      "backfilled",
		Timestamp: now.Add(-100 * time.Millisecond),
	})
	// Distinct ID arriving during active window is captured once.
	h.Publish(Message{
		ID:        "live-2",
		Platform:  PlatformYouTube,
		Username:  "viewer",
		Text:      "live",
		Timestamp: now.Add(-2 * time.Second),
	})

	got, ok := h.GetRecording(rec.ID)
	if !ok || len(got.Messages) != 2 || got.Messages[0].ID != "dup-1" || got.Messages[1].ID != "live-2" {
		t.Fatalf("GetRecording = %+v, ok=%v; want [dup-1, live-2]", got, ok)
	}
}

func TestHubRecordingPastWindowFiltersByUpstreamTimestamp(t *testing.T) {
	h := NewHub(Options{HistorySize: 10})
	now := time.Now().UTC()
	startAt := now.Add(-5 * time.Minute)

	h.Publish(Message{ID: "before", Platform: PlatformYouTube, Username: "u", Text: "old", Timestamp: startAt.Add(-time.Second)})
	h.Publish(Message{ID: "inside", Platform: PlatformYouTube, Username: "u", Text: "hit", Timestamp: startAt.Add(30 * time.Second)})
	h.Publish(Message{ID: "after", Platform: PlatformYouTube, Username: "u", Text: "late", Timestamp: startAt.Add(time.Minute + time.Second)})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	rec, err := h.StartRecording(ctx, startAt, time.Minute, Filter{})
	if err != nil {
		t.Fatalf("StartRecording past window: %v", err)
	}
	if !rec.Done || len(rec.Messages) != 1 || rec.Messages[0].ID != "inside" {
		t.Fatalf("expected only [inside] in completed past window, got %+v", rec)
	}
}

func TestHubRecordingBounds(t *testing.T) {
	h := NewHub(Options{HistorySize: 10})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	if _, err := h.StartRecording(ctx, time.Time{}, 24*time.Hour+time.Second, Filter{}); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("expected ErrInvalidInput for duration > 24h, got %v", err)
	}

	tooOld := time.Now().UTC().Add(-30*24*time.Hour - time.Minute)
	if _, err := h.StartRecording(ctx, tooOld, time.Minute, Filter{}); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("expected ErrInvalidInput for start_at > 30d ago, got %v", err)
	}

	for i := range maxActiveRecordings {
		if _, err := h.StartRecording(ctx, time.Time{}, time.Minute, Filter{}); err != nil {
			t.Fatalf("StartRecording #%d failed: %v", i+1, err)
		}
	}
	if _, err := h.StartRecording(ctx, time.Time{}, time.Minute, Filter{}); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("expected ErrInvalidInput when > %d active recordings, got %v", maxActiveRecordings, err)
	}
}
