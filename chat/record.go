package chat

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strconv"
	"time"
)

const (
	maxRecordings        = 100
	maxRecordingDuration = 24 * time.Hour
	maxActiveRecordings  = 10
	maxRecordingLookback = 30 * 24 * time.Hour
)

// Recording holds chats captured over an explicit [StartAt, EndAt] window.
type Recording struct {
	ID       string    `json:"id"`
	StartAt  time.Time `json:"start_at"`
	EndAt    time.Time `json:"end_at"`
	Filter   Filter    `json:"filter"`
	Done     bool      `json:"done"`
	Messages []Message `json:"messages"`
}

type activeRecorder struct {
	rec  *Recording
	seen map[string]struct{}
}

// StartRecording captures messages matching f over [startAt, startAt+duration].
// If startAt is zero, it defaults to now. When EndAt elapses, the Hub emits an EventRecording pub/sub message.
func (h *Hub) StartRecording(ctx context.Context, startAt time.Time, duration time.Duration, f Filter) (Recording, error) {
	if duration <= 0 {
		return Recording{}, fmt.Errorf("%w: duration must be positive", ErrInvalidInput)
	}
	if duration > maxRecordingDuration {
		return Recording{}, fmt.Errorf("%w: duration must not exceed %s", ErrInvalidInput, maxRecordingDuration)
	}
	now := time.Now().UTC()
	if startAt.IsZero() {
		startAt = now
	} else {
		startAt = startAt.UTC()
		if startAt.Before(now.Add(-maxRecordingLookback)) {
			return Recording{}, fmt.Errorf("%w: start_at must not be older than %s", ErrInvalidInput, maxRecordingLookback)
		}
	}
	endAt := startAt.Add(duration)
	alreadyDone := !now.Before(endAt)

	backfill := h.Between(startAt, endAt, f)
	seen := make(map[string]struct{}, len(backfill))
	for _, m := range backfill {
		if m.ID != "" {
			seen[m.ID] = struct{}{}
		}
	}

	h.recMu.Lock()
	if !alreadyDone && len(h.activeRecs) >= maxActiveRecordings {
		h.recMu.Unlock()
		return Recording{}, fmt.Errorf("%w: too many active recordings (max %d)", ErrInvalidInput, maxActiveRecordings)
	}
	id := fmt.Sprintf("rec-%d", h.nextRec.Add(1))
	rec := &Recording{
		ID:       id,
		StartAt:  startAt,
		EndAt:    endAt,
		Filter:   f,
		Done:     alreadyDone,
		Messages: backfill,
	}
	h.storeRecordingLocked(rec)
	if !alreadyDone {
		h.activeRecs[id] = &activeRecorder{rec: rec, seen: seen}
		h.hasActiveRecs.Store(true)
	}
	snap := cloneRecording(rec)
	h.recMu.Unlock()

	if alreadyDone {
		h.emitRecordingDone(snap)
		return snap, nil
	}

	go h.finishRecordingAt(ctx, id, endAt)
	return snap, nil
}

// GetRecording returns a snapshot of a recording by ID.
func (h *Hub) GetRecording(id string) (Recording, bool) {
	h.recMu.RLock()
	rec, ok := h.recordings[id]
	if ok {
		snap := cloneRecording(rec)
		h.recMu.RUnlock()
		return snap, true
	}
	h.recMu.RUnlock()

	if h.store != nil {
		stored, found, err := h.store.GetRecording(id)
		if err != nil {
			h.logger.Warn("store GetRecording failed", "id", id, "err", err)
			return Recording{}, false
		}
		if found {
			return stored, true
		}
	}
	return Recording{}, false
}

func (h *Hub) storeRecordingLocked(rec *Recording) {
	if len(h.recOrder) >= maxRecordings {
		oldest := h.recOrder[0]
		h.recOrder = h.recOrder[1:]
		if _, active := h.activeRecs[oldest]; !active {
			delete(h.recordings, oldest)
		}
	}
	h.recordings[rec.ID] = rec
	h.recOrder = append(h.recOrder, rec.ID)
}

func (h *Hub) captureForRecordings(m Message, receivedAt time.Time) {
	if !h.hasActiveRecs.Load() {
		return
	}
	h.recMu.Lock()
	for _, ar := range h.activeRecs {
		if receivedAt.Before(ar.rec.StartAt) || receivedAt.After(ar.rec.EndAt) {
			continue
		}
		if !ar.rec.Filter.Matches(m) {
			continue
		}
		if m.ID != "" {
			if _, dup := ar.seen[m.ID]; dup {
				continue
			}
			ar.seen[m.ID] = struct{}{}
		}
		ar.rec.Messages = append(ar.rec.Messages, m)
	}
	h.recMu.Unlock()
}

func (h *Hub) finishRecordingAt(ctx context.Context, id string, endAt time.Time) {
	wait := time.Until(endAt)
	if wait > 0 {
		timer := time.NewTimer(wait)
		defer timer.Stop()
		select {
		case <-timer.C:
		case <-ctx.Done():
		}
	}

	h.recMu.Lock()
	delete(h.activeRecs, id)
	h.hasActiveRecs.Store(len(h.activeRecs) > 0)
	rec, ok := h.recordings[id]
	if !ok {
		h.recMu.Unlock()
		return
	}
	rec.Done = true
	snap := cloneRecording(rec)
	if !slices.Contains(h.recOrder, id) {
		delete(h.recordings, id)
	}
	h.recMu.Unlock()

	h.emitRecordingDone(snap)
}

func (h *Hub) emitRecordingDone(rec Recording) {
	if h.store != nil {
		h.store.SaveRecording(rec)
	}
	msgs := rec.Messages
	if msgs == nil {
		msgs = []Message{}
	}
	payload, _ := json.Marshal(msgs)
	ev := Message{
		ID:        rec.ID,
		Event:     EventRecording,
		Timestamp: rec.EndAt,
		Text:      fmt.Sprintf("recording %s completed (%d messages)", rec.ID, len(msgs)),
		Meta: map[string]string{
			"recording_id":  rec.ID,
			"start_at":      rec.StartAt.Format(time.RFC3339Nano),
			"end_at":        rec.EndAt.Format(time.RFC3339Nano),
			"count":         strconv.Itoa(len(msgs)),
			"messages_json": string(payload),
		},
	}
	h.fanOut(ev)
}

func cloneRecording(r *Recording) Recording {
	out := *r
	if r.Messages != nil {
		out.Messages = make([]Message, len(r.Messages))
		copy(out.Messages, r.Messages)
	} else {
		out.Messages = []Message{}
	}
	return out
}
