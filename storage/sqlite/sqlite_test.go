package sqlite

import (
	"database/sql"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	_ "modernc.org/sqlite"

	"github.com/zukarusan/streamchat-gateway/chat"
)

func TestMemoryStoreBatchFlushAndCloseFlush(t *testing.T) {
	store, err := Open(Options{
		Path:          ":memory:",
		BatchSize:     2,
		FlushInterval: 50 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("Open(:memory:): %v", err)
	}

	base := time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC)
	store.AppendMessage(chat.Message{
		ID:        "m1",
		Platform:  chat.PlatformTwitch,
		Channel:   "ch1",
		UserID:    "u1",
		Username:  "alice",
		Text:      "first",
		Event:     chat.EventChat,
		Timestamp: base,
		Badges:    []string{"mod", "sub"},
		Meta:      map[string]string{"color": "#ff0000"},
	})
	store.AppendMessage(chat.Message{
		ID:        "m2",
		Platform:  chat.PlatformKick,
		Channel:   "ch2",
		Username:  "bob",
		Text:      "second",
		Event:     chat.EventSub,
		Timestamp: base.Add(time.Second),
	})
	store.AppendMessage(chat.Message{
		ID:        "m3",
		Platform:  chat.PlatformYouTube,
		Channel:   "ch3",
		Username:  "cara",
		Text:      "third",
		Event:     chat.EventChat,
		Timestamp: base.Add(2 * time.Second),
	})

	got, err := store.QueryBefore("", 10, chat.Filter{})
	if err != nil {
		t.Fatalf("QueryBefore: %v", err)
	}
	if len(got) != 3 || got[0].ID != "m1" || got[1].ID != "m2" || got[2].ID != "m3" {
		t.Fatalf("got = %+v, want [m1, m2, m3]", got)
	}
	if len(got[0].Badges) != 2 || got[0].Badges[0] != "mod" || got[0].Meta["color"] != "#ff0000" {
		t.Fatalf("metadata roundtrip mismatch: %+v", got[0])
	}

	if err := store.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	// Post-close writes must be safe non-blocking no-ops.
	store.AppendMessage(chat.Message{ID: "after-close", Platform: chat.PlatformTwitch, Username: "x", Text: "ignored"})
}

func TestDiskStoreReopenPreservesMessagesAndRecordings(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "nested", "streamchat.db")
	s1, err := Open(Options{
		Path:          dbPath,
		WALMode:       true,
		RetentionDays: 7,
		BatchSize:     10,
		FlushInterval: time.Second,
	})
	if err != nil {
		t.Fatalf("Open s1: %v", err)
	}

	base := time.Now().UTC().Add(-2 * time.Minute)
	m1 := chat.Message{ID: "d1", Platform: chat.PlatformTwitch, Channel: "c1", Username: "alice", Text: "hello", Event: chat.EventChat, Timestamp: base}
	m2 := chat.Message{ID: "d2", Platform: chat.PlatformKick, Channel: "c2", Username: "bob", Text: "world", Event: chat.EventSuperchat, Timestamp: base.Add(10 * time.Second)}
	s1.AppendMessage(m1)
	s1.AppendMessage(m2)

	rec := chat.Recording{
		ID:       "rec-1",
		StartAt:  base,
		EndAt:    base.Add(time.Minute),
		Filter:   chat.Filter{Platforms: []chat.Platform{chat.PlatformTwitch}},
		Done:     true,
		Messages: []chat.Message{m1},
	}
	s1.SaveRecording(rec)

	if err := s1.Close(); err != nil {
		t.Fatalf("Close s1: %v", err)
	}

	s2, err := Open(Options{
		Path:          dbPath,
		WALMode:       true,
		RetentionDays: 7,
	})
	if err != nil {
		t.Fatalf("Open s2: %v", err)
	}
	defer func() { _ = s2.Close() }()

	msgs, err := s2.QueryBefore("", 10, chat.Filter{})
	if err != nil {
		t.Fatalf("QueryBefore after reopen: %v", err)
	}
	if len(msgs) != 2 || msgs[0].ID != "d1" || msgs[1].ID != "d2" {
		t.Fatalf("msgs after reopen = %+v, want [d1, d2]", msgs)
	}

	gotRec, found, err := s2.GetRecording("rec-1")
	if err != nil || !found {
		t.Fatalf("GetRecording(rec-1) = %+v, found=%v, err=%v", gotRec, found, err)
	}
	if !gotRec.Done || len(gotRec.Messages) != 1 || gotRec.Messages[0].ID != "d1" ||
		len(gotRec.Filter.Platforms) != 1 || gotRec.Filter.Platforms[0] != chat.PlatformTwitch {
		t.Fatalf("recording mismatch after reopen: %+v", gotRec)
	}

	if _, missingFound, err := s2.GetRecording("nonexistent"); err != nil || missingFound {
		t.Fatalf("expected missing recording (false, nil), got found=%v err=%v", missingFound, err)
	}
}

func TestQueryBeforeCursorPaginationAndFilter(t *testing.T) {
	store, err := Open(Options{Path: ":memory:"})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = store.Close() }()

	base := time.Date(2026, 12, 30, 10, 0, 0, 0, time.UTC)
	inputs := []chat.Message{
		{ID: "m1", Platform: chat.PlatformTwitch, Channel: "c1", Username: "u1", Text: "100% legit", Event: chat.EventChat, Timestamp: base},
		{ID: "m2", Platform: chat.PlatformKick, Channel: "c2", Username: "u2", Text: "two", Event: chat.EventChat, Timestamp: base.Add(time.Second)},
		{ID: "m3", Platform: chat.PlatformTwitch, Channel: "c1", Username: "u3", Text: "three", Event: chat.EventChat, Timestamp: base.Add(2 * time.Second)},
		{ID: "m4", Platform: chat.PlatformYouTube, Channel: "c3", Username: "u4", Text: "four", Event: chat.EventChat, Timestamp: base.Add(3 * time.Second)},
		{ID: "m5", Platform: chat.PlatformTwitch, Channel: "c1", Username: "u5", Text: "five", Event: chat.EventChat, Timestamp: base.Add(4 * time.Second)},
	}
	for _, m := range inputs {
		store.AppendMessage(m)
	}

	p1, err := store.QueryBefore("", 2, chat.Filter{})
	if err != nil || len(p1) != 2 || p1[0].ID != "m4" || p1[1].ID != "m5" {
		t.Fatalf("page 1 = %+v, err=%v; want [m4, m5]", p1, err)
	}
	p2, err := store.QueryBefore(p1[0].ID, 2, chat.Filter{})
	if err != nil || len(p2) != 2 || p2[0].ID != "m2" || p2[1].ID != "m3" {
		t.Fatalf("page 2 = %+v, err=%v; want [m2, m3]", p2, err)
	}
	p3, err := store.QueryBefore(p2[0].ID, 2, chat.Filter{})
	if err != nil || len(p3) != 1 || p3[0].ID != "m1" {
		t.Fatalf("page 3 = %+v, err=%v; want [m1]", p3, err)
	}
	p4, err := store.QueryBefore(p3[0].ID, 2, chat.Filter{})
	if err != nil || len(p4) != 0 {
		t.Fatalf("page 4 = %+v, err=%v; want empty", p4, err)
	}

	unknown, err := store.QueryBefore("unknown-cursor", 2, chat.Filter{})
	if err != nil || len(unknown) != 0 {
		t.Fatalf("unknown cursor = %+v, err=%v; want empty", unknown, err)
	}

	twFilter := chat.Filter{Platforms: []chat.Platform{chat.PlatformTwitch}}
	fp1, err := store.QueryBefore("", 2, twFilter)
	if err != nil || len(fp1) != 2 || fp1[0].ID != "m3" || fp1[1].ID != "m5" {
		t.Fatalf("filtered page 1 = %+v, err=%v; want [m3, m5]", fp1, err)
	}
	fp2, err := store.QueryBefore(fp1[0].ID, 2, twFilter)
	if err != nil || len(fp2) != 1 || fp2[0].ID != "m1" {
		t.Fatalf("filtered page 2 = %+v, err=%v; want [m1]", fp2, err)
	}

	percentFilter := chat.Filter{Contains: "100%"}
	matched, err := store.QueryBefore("", 10, percentFilter)
	if err != nil || len(matched) != 1 || matched[0].ID != "m1" {
		t.Fatalf("contains filter = %+v, err=%v; want [m1]", matched, err)
	}
}

func TestQueryRange(t *testing.T) {
	store, err := Open(Options{Path: ":memory:"})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = store.Close() }()

	base := time.Date(2026, 12, 30, 0, 0, 0, 0, time.UTC)
	store.AppendMessage(chat.Message{ID: "before", Platform: chat.PlatformTwitch, Username: "a", Text: "x", Timestamp: base.Add(-time.Second)})
	store.AppendMessage(chat.Message{ID: "start", Platform: chat.PlatformTwitch, Username: "a", Text: "x", Timestamp: base})
	store.AppendMessage(chat.Message{ID: "mid", Platform: chat.PlatformKick, Username: "b", Text: "x", Timestamp: base.Add(30 * time.Second)})
	store.AppendMessage(chat.Message{ID: "end", Platform: chat.PlatformYouTube, Username: "c", Text: "x", Timestamp: base.Add(time.Minute)})
	store.AppendMessage(chat.Message{ID: "after", Platform: chat.PlatformTwitch, Username: "d", Text: "x", Timestamp: base.Add(time.Minute + time.Second)})

	got, err := store.QueryRange(base, base.Add(time.Minute), chat.Filter{})
	if err != nil || len(got) != 3 || got[0].ID != "start" || got[1].ID != "mid" || got[2].ID != "end" {
		t.Fatalf("QueryRange = %+v, err=%v; want [start, mid, end]", got, err)
	}

	kickOnly, err := store.QueryRange(base, base.Add(time.Minute), chat.Filter{Platforms: []chat.Platform{chat.PlatformKick}})
	if err != nil || len(kickOnly) != 1 || kickOnly[0].ID != "mid" {
		t.Fatalf("QueryRange filtered = %+v, err=%v; want [mid]", kickOnly, err)
	}

	inverted, err := store.QueryRange(base.Add(time.Minute), base, chat.Filter{})
	if err != nil || len(inverted) != 0 {
		t.Fatalf("QueryRange inverted = %+v, err=%v; want empty", inverted, err)
	}
}

func TestRetentionPruning(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "retention.db")
	s1, err := Open(Options{Path: dbPath, RetentionDays: 0})
	if err != nil {
		t.Fatalf("Open s1: %v", err)
	}

	now := time.Now().UTC()
	s1.AppendMessage(chat.Message{ID: "expired", Platform: chat.PlatformTwitch, Username: "old", Text: "gone", Timestamp: now.Add(-10 * 24 * time.Hour)})
	s1.AppendMessage(chat.Message{ID: "fresh", Platform: chat.PlatformTwitch, Username: "new", Text: "keep", Timestamp: now.Add(-time.Hour)})
	if err := s1.Close(); err != nil {
		t.Fatalf("Close s1: %v", err)
	}

	s2, err := Open(Options{Path: dbPath, RetentionDays: 7})
	if err != nil {
		t.Fatalf("Open s2 with retention: %v", err)
	}
	defer func() { _ = s2.Close() }()

	got, err := s2.QueryBefore("", 10, chat.Filter{})
	if err != nil {
		t.Fatalf("QueryBefore: %v", err)
	}
	if len(got) != 1 || got[0].ID != "fresh" {
		t.Fatalf("expected only fresh message after pruning, got %+v", got)
	}
}

func TestWALModeEnabledOnDisk(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "wal.db")
	store, err := Open(Options{Path: dbPath, WALMode: true})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	store.AppendMessage(chat.Message{ID: "w1", Platform: chat.PlatformTwitch, Username: "u", Text: "wal"})
	if err := store.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("sql.Open: %v", err)
	}
	defer func() { _ = db.Close() }()

	var mode string
	if err := db.QueryRow("PRAGMA journal_mode;").Scan(&mode); err != nil {
		t.Fatalf("PRAGMA journal_mode: %v", err)
	}
	if mode != "wal" {
		t.Fatalf("journal_mode = %q, want \"wal\"", mode)
	}
}

func TestQueryBeforeLimitClamping(t *testing.T) {
	store, err := Open(Options{Path: ":memory:"})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = store.Close() }()

	base := time.Date(2026, 12, 30, 0, 0, 0, 0, time.UTC)
	for i := range 1050 {
		store.AppendMessage(chat.Message{
			ID:        fmt.Sprintf("m-%04d", i),
			Platform:  chat.PlatformTwitch,
			Username:  "u",
			Text:      "msg",
			Timestamp: base.Add(time.Duration(i) * time.Millisecond),
		})
	}

	defMsgs, err := store.QueryBefore("", 0, chat.Filter{})
	if err != nil {
		t.Fatalf("QueryBefore(0): %v", err)
	}
	if len(defMsgs) != defaultQueryLimit {
		t.Fatalf("QueryBefore(0) len = %d, want %d", len(defMsgs), defaultQueryLimit)
	}

	maxMsgs, err := store.QueryBefore("", 5000, chat.Filter{})
	if err != nil {
		t.Fatalf("QueryBefore(5000): %v", err)
	}
	if len(maxMsgs) != maxQueryLimit {
		t.Fatalf("QueryBefore(5000) len = %d, want %d", len(maxMsgs), maxQueryLimit)
	}
}
