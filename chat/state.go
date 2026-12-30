package chat

import (
	"cmp"
	"encoding/json"
	"slices"
	"time"
)

// ConnectionState describes an adapter instance's live connection lifecycle.
type ConnectionState string

const (
	StateNotConnected   ConnectionState = "not_connected"
	StateConnecting     ConnectionState = "connecting"
	StateWaitingForLive ConnectionState = "waiting_for_live"
	StateConnected      ConnectionState = "connected"
)

// ServiceStatus captures live connection and audience telemetry for one adapter instance.
// Viewers and Followers use -1 to indicate an unknown count.
type ServiceStatus struct {
	TypeID                string          `json:"type_id"`
	InstanceID            string          `json:"instance_id"`
	Name                  string          `json:"name"`
	Enabled               bool            `json:"enabled"`
	ConnectionState       ConnectionState `json:"connection_state"`
	Viewers               int             `json:"viewers"`
	ViewersCounterEnabled bool            `json:"viewers_counter_enabled"`
	Followers             int             `json:"followers"`
	Detail                string          `json:"detail,omitempty"`
}

// StateSnapshot reports all registered service statuses and the aggregated viewer count.
type StateSnapshot struct {
	Services []ServiceStatus `json:"services"`
	Viewers  int             `json:"viewers"`
}

// IngestResult summarizes the outcome of a local event ingestion batch.
type IngestResult struct {
	Added   []string `json:"added"`
	Ignored []string `json:"ignored"`
	Updated []string `json:"updated"`
	Removed []string `json:"removed"`
}

// StatusReporter is optionally implemented by adapters that report live connection/viewer telemetry.
type StatusReporter interface {
	SetStatusCallback(fn func(ServiceStatus))
}

func serviceKey(s ServiceStatus) string {
	return s.TypeID + ":" + s.InstanceID
}

// SetServiceStatus records status for a service instance and emits EventStateChanged if it changed.
func (h *Hub) SetServiceStatus(s ServiceStatus) {
	key := serviceKey(s)

	h.stateMu.Lock()
	if prev, ok := h.services[key]; ok && prev == s {
		h.stateMu.Unlock()
		return
	}
	h.services[key] = s
	snap := h.snapshotLocked()
	h.stateMu.Unlock()

	payload, _ := json.Marshal(snap)
	ev := Message{
		ID:        key,
		Platform:  Platform(s.TypeID),
		Channel:   s.InstanceID,
		Event:     EventStateChanged,
		Timestamp: time.Now().UTC(),
		Text:      string(s.ConnectionState),
		Meta: map[string]string{
			"type_id":          s.TypeID,
			"instance_id":      s.InstanceID,
			"connection_state": string(s.ConnectionState),
			"state_json":       string(payload),
		},
	}
	h.fanOut(ev)
}

// State returns a deterministic snapshot of all service statuses and total enabled viewers.
func (h *Hub) State() StateSnapshot {
	h.stateMu.RLock()
	defer h.stateMu.RUnlock()
	return h.snapshotLocked()
}

func (h *Hub) snapshotLocked() StateSnapshot {
	svcs := make([]ServiceStatus, 0, len(h.services))
	total := 0
	for _, s := range h.services {
		svcs = append(svcs, s)
		if s.Enabled && s.ViewersCounterEnabled && s.Viewers >= 0 {
			total += s.Viewers
		}
	}
	slices.SortFunc(svcs, func(a, b ServiceStatus) int {
		if c := cmp.Compare(a.TypeID, b.TypeID); c != 0 {
			return c
		}
		return cmp.Compare(a.InstanceID, b.InstanceID)
	})
	return StateSnapshot{
		Services: svcs,
		Viewers:  total,
	}
}

// IngestLocal applies externally supplied events to local history and pub/sub without sending upstream.
// Duplicate IDs are ignored unless Edited, MarkedAsDeleted, or DeletedOnPlatform updates an existing entry.
func (h *Hub) IngestLocal(msgs []Message) IngestResult {
	res := IngestResult{
		Added:   []string{},
		Ignored: []string{},
		Updated: []string{},
		Removed: []string{},
	}
	if len(msgs) == 0 {
		return res
	}

	receivedAt := time.Now().UTC()
	var toCapture []Message
	var toFanOut []Message

	h.cfgMu.RLock()
	policy := h.policy
	publishFilter := h.publishFilter
	h.cfgMu.RUnlock()

	h.histMu.Lock()
	for _, m := range msgs {
		origTSZero := m.Timestamp.IsZero()
		if m.Event == "" {
			m.Event = EventChat
		}
		if origTSZero {
			m.Timestamp = receivedAt
		}

		idx, found := h.findHistoryIndexLocked(m.ID)
		if found {
			cur := h.history[idx]
			if m.Edited {
				applyEdit(&cur, m, origTSZero)
				h.history[idx] = cur
				res.Updated = append(res.Updated, m.ID)
				ev := cur
				ev.Event = EventMessageChanged
				toFanOut = append(toFanOut, ev)
				continue
			}
			markedChange := (m.MarkedAsDeleted && !cur.MarkedAsDeleted) || (m.DeletedOnPlatform && !cur.DeletedOnPlatform)
			if markedChange {
				if m.MarkedAsDeleted {
					cur.MarkedAsDeleted = true
				}
				if m.DeletedOnPlatform {
					cur.DeletedOnPlatform = true
				}
				h.history[idx] = cur
				res.Updated = append(res.Updated, m.ID)
				ev := cur
				ev.Event = EventMessageChanged
				toFanOut = append(toFanOut, ev)
				continue
			}
			res.Ignored = append(res.Ignored, m.ID)
			continue
		}

		if m.MarkedAsDeleted {
			if m.ID != "" {
				res.Ignored = append(res.Ignored, m.ID)
			}
			continue
		}

		if !policy.Allow(m) {
			if m.ID != "" {
				res.Ignored = append(res.Ignored, m.ID)
			}
			continue
		}

		if h.count == len(h.history) {
			evicted := h.history[h.head]
			if evicted.ID != "" {
				res.Removed = append(res.Removed, evicted.ID)
				ev := evicted
				ev.Event = EventMessageRemoved
				toFanOut = append(toFanOut, ev)
			}
		}

		h.history[h.head] = m
		h.head = (h.head + 1) % len(h.history)
		if h.count < len(h.history) {
			h.count++
		}
		if m.ID != "" {
			res.Added = append(res.Added, m.ID)
		}
		toCapture = append(toCapture, m)
		if publishFilter.Matches(m) {
			toFanOut = append(toFanOut, m)
		}
	}
	h.histMu.Unlock()

	for _, m := range toCapture {
		if h.store != nil {
			h.store.AppendMessage(m)
		}
		h.captureForRecordings(m, receivedAt)
	}
	for _, ev := range toFanOut {
		h.fanOut(ev)
	}
	return res
}

// shortcut: linear ring-buffer scan by ID is O(history_size); add an ID->slot index map if history grows past tens of thousands.
func (h *Hub) findHistoryIndexLocked(id string) (int, bool) {
	if id == "" || h.count == 0 {
		return -1, false
	}
	capLen := len(h.history)
	for i := 0; i < h.count; i++ {
		idx := (h.head - 1 - i + capLen) % capLen
		if h.history[idx].ID == id {
			return idx, true
		}
	}
	return -1, false
}

func applyEdit(cur *Message, incoming Message, origTSZero bool) {
	cur.Text = incoming.Text
	cur.Edited = true
	if incoming.DeletedOnPlatform {
		cur.DeletedOnPlatform = true
	}
	if incoming.MarkedAsDeleted {
		cur.MarkedAsDeleted = true
	}
	if incoming.Avatar != "" {
		cur.Avatar = incoming.Avatar
	}
	if incoming.Color != "" {
		cur.Color = incoming.Color
	}
	if incoming.Reply != nil {
		cur.Reply = incoming.Reply
	}
	if incoming.Visibility != nil {
		cur.Visibility = incoming.Visibility
	}
	if incoming.MentionedAs != "" {
		cur.MentionedAs = incoming.MentionedAs
	}
	if incoming.Link != "" {
		cur.Link = incoming.Link
	}
	if incoming.Badges != nil {
		cur.Badges = incoming.Badges
	}
	if incoming.Meta != nil {
		cur.Meta = incoming.Meta
	}
	if !origTSZero {
		cur.Timestamp = incoming.Timestamp
	}
}
