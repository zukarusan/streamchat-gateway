package chat

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	defaultHistorySize = 1000
	defaultSubBuffer   = 64
	defaultIngressBuf  = 256
)

var (
	ErrUnknownPlatform = errors.New("unknown or unregistered platform")
	ErrInvalidInput    = errors.New("invalid input")
)

type Options struct {
	HistorySize   int
	IngressPolicy *IngressPolicy
	// PublishFilter gates which messages are broadcast to pub/sub subscribers.
	// History still stores all messages allowed by IngressPolicy.
	PublishFilter Filter
	Store         Store
	Logger        *slog.Logger
}

type subscriber struct {
	filter Filter
	ch     chan Message
}

// Hub aggregates platform adapters, stores recent history, and fans out filtered pub/sub streams.
type Hub struct {
	cfgMu         sync.RWMutex
	policy        *IngressPolicy
	publishFilter Filter
	logger        *slog.Logger

	// shortcut: in-memory ring buffer loses history on restart unless backed by Store.
	histMu  sync.RWMutex
	history []Message
	head    int
	count   int
	store   Store

	subMu   sync.RWMutex
	subs    map[uint64]*subscriber
	nextSub uint64
	dropped atomic.Uint64

	adpMu    sync.RWMutex
	adapters map[Platform]Adapter

	stateMu  sync.RWMutex
	services map[string]ServiceStatus

	// shortcut: in-memory recordings map (capped at maxRecordings) resets on restart; move to SQLite/object storage for durable recordings.
	recMu         sync.RWMutex
	recordings    map[string]*Recording
	recOrder      []string
	activeRecs    map[string]*activeRecorder
	hasActiveRecs atomic.Bool
	nextRec       atomic.Uint64
}

func NewHub(opts Options) *Hub {
	size := opts.HistorySize
	if size <= 0 {
		size = defaultHistorySize
	}
	logger := opts.Logger
	if logger == nil {
		logger = slog.Default()
	}
	return &Hub{
		policy:        opts.IngressPolicy,
		publishFilter: opts.PublishFilter,
		logger:        logger,
		history:       make([]Message, size),
		store:         opts.Store,
		subs:          make(map[uint64]*subscriber),
		adapters:      make(map[Platform]Adapter),
		services:      make(map[string]ServiceStatus),
		recordings:    make(map[string]*Recording),
		activeRecs:    make(map[string]*activeRecorder),
	}
}

func (h *Hub) Register(a Adapter) {
	h.adpMu.Lock()
	h.adapters[a.Platform()] = a
	h.adpMu.Unlock()
	if sr, ok := a.(StatusReporter); ok {
		sr.SetStatusCallback(h.SetServiceStatus)
	}
}

// SetIngressPolicy replaces the hub's ingress filter policy atomically for subsequent messages.
func (h *Hub) SetIngressPolicy(p *IngressPolicy) {
	h.cfgMu.Lock()
	h.policy = p
	h.cfgMu.Unlock()
}

// SetPublishFilter replaces the hub's pub/sub broadcast filter atomically for subsequent messages.
func (h *Hub) SetPublishFilter(f Filter) {
	h.cfgMu.Lock()
	h.publishFilter = cloneFilter(f)
	h.cfgMu.Unlock()
}

// PublishFilter returns a copy of the hub's current pub/sub broadcast filter.
func (h *Hub) PublishFilter() Filter {
	h.cfgMu.RLock()
	f := cloneFilter(h.publishFilter)
	h.cfgMu.RUnlock()
	return f
}

func cloneFilter(f Filter) Filter {
	f.Platforms = slices.Clone(f.Platforms)
	f.Channels = slices.Clone(f.Channels)
	f.Events = slices.Clone(f.Events)
	f.Users = slices.Clone(f.Users)
	return f
}

// Publish ingests a single message, applies ecosystem filtering, stores it, and broadcasts to matching subscribers.
func (h *Hub) Publish(m Message) bool {
	receivedAt := time.Now().UTC()
	if m.Event == "" {
		m.Event = EventChat
	}
	if m.Timestamp.IsZero() {
		m.Timestamp = receivedAt
	}
	h.cfgMu.RLock()
	policy := h.policy
	publishFilter := h.publishFilter
	h.cfgMu.RUnlock()

	if !policy.Allow(m) {
		return false
	}

	h.histMu.Lock()
	h.history[h.head] = m
	h.head = (h.head + 1) % len(h.history)
	if h.count < len(h.history) {
		h.count++
	}
	h.histMu.Unlock()

	if h.store != nil {
		h.store.AppendMessage(m)
	}

	h.captureForRecordings(m, receivedAt)

	if !publishFilter.Matches(m) {
		return true
	}

	h.fanOut(m)
	return true
}

func (h *Hub) fanOut(m Message) {
	h.subMu.RLock()
	for _, sub := range h.subs {
		if !sub.filter.Matches(m) {
			continue
		}
		select {
		case sub.ch <- m:
		default:
			// Drop for slow consumers so one stalled client cannot block platform ingestion.
			h.dropped.Add(1)
		}
	}
	h.subMu.RUnlock()
}

// Subscribe returns a channel receiving realtime messages matching f until ctx is canceled.
func (h *Hub) Subscribe(ctx context.Context, f Filter, bufSize int) <-chan Message {
	if bufSize <= 0 {
		bufSize = defaultSubBuffer
	}
	sub := &subscriber{
		filter: f,
		ch:     make(chan Message, bufSize),
	}
	h.subMu.Lock()
	h.nextSub++
	id := h.nextSub
	h.subs[id] = sub
	h.subMu.Unlock()

	go func() {
		<-ctx.Done()
		h.subMu.Lock()
		delete(h.subs, id)
		close(sub.ch)
		h.subMu.Unlock()
	}()
	return sub.ch
}

// Query returns messages matching f, optionally bounded by a trailing time window and/or latest N limit, in chronological order.
func (h *Hub) Query(limit int, window time.Duration, f Filter) []Message {
	var from time.Time
	if window > 0 {
		from = time.Now().UTC().Add(-window)
	}
	return h.QueryRange(limit, from, time.Time{}, f)
}

// QueryBefore returns up to limit messages matching f before the message with beforeID
// (or the latest messages when beforeID is empty), in chronological order.
func (h *Hub) QueryBefore(beforeID string, limit int, f Filter) []Message {
	if limit < 0 {
		return nil
	}
	if h.store != nil {
		msgs, err := h.store.QueryBefore(beforeID, limit, f)
		if err == nil {
			return msgs
		}
		h.logger.Warn("store QueryBefore failed; falling back to ring buffer", "err", err)
	}
	return h.queryBeforeMemory(beforeID, limit, f)
}

func (h *Hub) queryBeforeMemory(beforeID string, limit int, f Filter) []Message {
	h.histMu.RLock()
	defer h.histMu.RUnlock()

	if h.count == 0 {
		return nil
	}

	capLen := len(h.history)
	startOffset := 0
	if beforeID != "" {
		found := false
		for i := 0; i < h.count; i++ {
			idx := (h.head - 1 - i + capLen) % capLen
			if h.history[idx].ID == beforeID {
				startOffset = i + 1
				found = true
				break
			}
		}
		if !found {
			return nil
		}
	}

	remaining := h.count - startOffset
	if remaining <= 0 {
		return nil
	}
	capHint := remaining
	if limit > 0 && limit < capHint {
		capHint = limit
	}
	rev := make([]Message, 0, capHint)
	for i := startOffset; i < h.count; i++ {
		idx := (h.head - 1 - i + capLen) % capLen
		m := h.history[idx]
		if !f.Matches(m) {
			continue
		}
		rev = append(rev, m)
		if limit > 0 && len(rev) >= limit {
			break
		}
	}

	// Reverse into oldest-to-newest chronological order.
	for i, j := 0, len(rev)-1; i < j; i, j = i+1, j-1 {
		rev[i], rev[j] = rev[j], rev[i]
	}
	return rev
}

// QueryRange returns messages matching f within the inclusive [from, to] time range,
// optionally bounded to the latest limit matches, in chronological order.
// Zero from or to leaves that bound open.
func (h *Hub) QueryRange(limit int, from, to time.Time, f Filter) []Message {
	if limit < 0 || (!from.IsZero() && !to.IsZero() && from.After(to)) {
		return nil
	}

	if h.store != nil {
		if from.IsZero() && to.IsZero() {
			return h.QueryBefore("", limit, f)
		}
		h.histMu.RLock()
		useStore := h.count == 0 || from.IsZero()
		if !useStore {
			oldestIdx := (h.head - h.count + len(h.history)) % len(h.history)
			useStore = !from.After(h.history[oldestIdx].Timestamp)
		}
		h.histMu.RUnlock()

		if useStore {
			msgs, err := h.store.QueryRange(from, to, f)
			if err == nil {
				if limit > 0 && len(msgs) > limit {
					msgs = msgs[len(msgs)-limit:]
				}
				return msgs
			}
			h.logger.Warn("store QueryRange failed; falling back to ring buffer", "err", err)
		}
	}

	h.histMu.RLock()
	defer h.histMu.RUnlock()

	if h.count == 0 {
		return nil
	}

	capHint := h.count
	if limit > 0 && limit < capHint {
		capHint = limit
	}
	rev := make([]Message, 0, capHint)
	capLen := len(h.history)

	for i := 0; i < h.count; i++ {
		idx := (h.head - 1 - i + capLen) % capLen
		m := h.history[idx]
		if !from.IsZero() && m.Timestamp.Before(from) {
			continue
		}
		if !to.IsZero() && m.Timestamp.After(to) {
			continue
		}
		if !f.Matches(m) {
			continue
		}
		rev = append(rev, m)
		if limit > 0 && len(rev) >= limit {
			break
		}
	}

	// Reverse into oldest-to-newest chronological order.
	for i, j := 0, len(rev)-1; i < j; i, j = i+1, j-1 {
		rev[i], rev[j] = rev[j], rev[i]
	}
	return rev
}

func (h *Hub) Between(from, to time.Time, f Filter) []Message {
	return h.QueryRange(0, from, to, f)
}

func (h *Hub) LatestN(n int, f Filter) []Message {
	return h.Query(n, 0, f)
}

func (h *Hub) Since(window time.Duration, f Filter) []Message {
	return h.Query(0, window, f)
}

// Send dispatches an admin message to the target platform adapter.
func (h *Hub) Send(ctx context.Context, platform Platform, channel, text string) error {
	if !platform.Valid() || strings.TrimSpace(channel) == "" || strings.TrimSpace(text) == "" {
		return ErrInvalidInput
	}
	h.adpMu.RLock()
	a, ok := h.adapters[platform]
	h.adpMu.RUnlock()
	if !ok {
		return fmt.Errorf("%w: %s", ErrUnknownPlatform, platform)
	}
	return a.Send(ctx, channel, text)
}

// Start runs all registered adapters concurrently and fans messages into the Hub until ctx is canceled.
func (h *Hub) Start(ctx context.Context) {
	h.adpMu.RLock()
	adapters := make([]Adapter, 0, len(h.adapters))
	for _, a := range h.adapters {
		adapters = append(adapters, a)
	}
	h.adpMu.RUnlock()

	if len(adapters) == 0 {
		<-ctx.Done()
		return
	}

	ingress := make(chan Message, defaultIngressBuf)
	var wg sync.WaitGroup

	for _, a := range adapters {
		wg.Add(1)
		go func(adp Adapter) {
			defer wg.Done()
			if err := adp.Run(ctx, ingress); err != nil && !errors.Is(err, context.Canceled) {
				h.logger.Error("adapter stopped with error", "platform", adp.Platform(), "err", err)
			}
		}(a)
	}

	go func() {
		wg.Wait()
		close(ingress)
	}()

	for {
		select {
		case m, ok := <-ingress:
			if !ok {
				return
			}
			h.Publish(m)
		case <-ctx.Done():
			return
		}
	}
}

func (h *Hub) Dropped() uint64 {
	return h.dropped.Load()
}
