package chat

import (
	"context"
	"encoding/json"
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

	start := time.Now().UTC().Add(30 * time.Millisecond)
	rec, err := h.StartRecording(ctx, start, 120*time.Millisecond, Filter{Platforms: []Platform{PlatformTwitch}})
	if err != nil {
		t.Fatalf("StartRecording: %v", err)
	}
	if rec.Done {
		t.Fatal("expected recording to be active")
	}

	// Before start: ignored.
	h.Publish(Message{ID: "early", Platform: PlatformTwitch, Username: "a", Text: "too early", Timestamp: start.Add(-10 * time.Millisecond)})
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
