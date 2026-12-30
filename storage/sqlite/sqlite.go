package sqlite

import (
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	_ "modernc.org/sqlite"

	"github.com/zukarusan/streamchat-gateway/chat"
)

const (
	defaultBatchSize     = 100
	defaultFlushInterval = 250 * time.Millisecond
	defaultQueueSize     = 4096
	pruneInterval        = time.Hour
)

const schemaSQL = `
CREATE TABLE IF NOT EXISTS messages (
	seq INTEGER PRIMARY KEY AUTOINCREMENT,
	id TEXT NOT NULL,
	platform TEXT NOT NULL,
	channel TEXT NOT NULL,
	user_id TEXT NOT NULL,
	username TEXT NOT NULL,
	text TEXT NOT NULL,
	event TEXT NOT NULL,
	ts_unix_ns INTEGER NOT NULL,
	badges_json TEXT NOT NULL,
	meta_json TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_messages_ts ON messages (ts_unix_ns);
CREATE INDEX IF NOT EXISTS idx_messages_id ON messages (id);

CREATE TABLE IF NOT EXISTS recordings (
	id TEXT PRIMARY KEY,
	start_unix_ns INTEGER NOT NULL,
	end_unix_ns INTEGER NOT NULL,
	filter_json TEXT NOT NULL,
	done INTEGER NOT NULL,
	messages_json TEXT NOT NULL,
	created_unix_ns INTEGER NOT NULL
);
`

const (
	insertMessageSQL = `INSERT INTO messages (id, platform, channel, user_id, username, text, event, ts_unix_ns, badges_json, meta_json) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`
	upsertRecSQL     = `INSERT OR REPLACE INTO recordings (id, start_unix_ns, end_unix_ns, filter_json, done, messages_json, created_unix_ns) VALUES (?, ?, ?, ?, ?, ?, ?)`
)

type Options struct {
	Path          string
	WALMode       bool
	RetentionDays int
	BatchSize     int
	FlushInterval time.Duration
	QueueSize     int
	Logger        *slog.Logger
}

type writeItem struct {
	msg *chat.Message
	rec *chat.Recording
}

// Store implements chat.Store backed by SQLite (modernc.org/sqlite) with a non-blocking async batch writer.
type Store struct {
	db            *sql.DB
	retentionDays int
	batchSize     int
	flushInterval time.Duration
	logger        *slog.Logger

	writeCh chan writeItem
	flushCh chan chan struct{}
	stopCh  chan struct{}
	doneCh  chan struct{}

	closed    atomic.Bool
	closeOnce sync.Once
	dropped   atomic.Uint64
}

// Open opens (or creates) a SQLite store, initializes tables/indexes, optionally prunes expired rows,
// and starts the background batch writer goroutine.
func Open(opts Options) (*Store, error) {
	path := strings.TrimSpace(opts.Path)
	if path == "" {
		return nil, errors.New("sqlite path must not be empty")
	}
	if opts.RetentionDays < 0 {
		return nil, fmt.Errorf("invalid retention_days %d: must be >= 0", opts.RetentionDays)
	}

	isMemory := path == ":memory:" || strings.HasPrefix(path, "file::memory:")
	if !isMemory {
		if err := os.MkdirAll(filepath.Dir(path), 0o750); err != nil {
			return nil, fmt.Errorf("create sqlite parent dir: %w", err)
		}
	}

	db, err := sql.Open("sqlite", path)
	if err != nil {
		return nil, fmt.Errorf("open sqlite %q: %w", path, err)
	}
	if isMemory {
		// Required so database/sql connections share the same in-memory SQLite database.
		db.SetMaxOpenConns(1)
	}

	if opts.WALMode && !isMemory {
		if _, err := db.Exec("PRAGMA journal_mode=WAL; PRAGMA busy_timeout=5000;"); err != nil {
			_ = db.Close()
			return nil, fmt.Errorf("configure sqlite WAL mode: %w", err)
		}
	}

	if _, err := db.Exec(schemaSQL); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("init sqlite schema: %w", err)
	}

	if opts.RetentionDays > 0 {
		if err := pruneExpired(db, opts.RetentionDays, time.Now().UTC()); err != nil {
			_ = db.Close()
			return nil, fmt.Errorf("prune expired sqlite rows: %w", err)
		}
	}

	batchSize := opts.BatchSize
	if batchSize <= 0 {
		batchSize = defaultBatchSize
	}
	flushInterval := opts.FlushInterval
	if flushInterval <= 0 {
		flushInterval = defaultFlushInterval
	}
	queueSize := opts.QueueSize
	if queueSize <= 0 {
		queueSize = defaultQueueSize
	}
	logger := opts.Logger
	if logger == nil {
		logger = slog.Default()
	}

	s := &Store{
		db:            db,
		retentionDays: opts.RetentionDays,
		batchSize:     batchSize,
		flushInterval: flushInterval,
		logger:        logger,
		writeCh:       make(chan writeItem, queueSize),
		flushCh:       make(chan chan struct{}),
		stopCh:        make(chan struct{}),
		doneCh:        make(chan struct{}),
	}
	go s.writerLoop()
	return s, nil
}

// AppendMessage enqueues a message for async persistence without blocking callers.
func (s *Store) AppendMessage(m chat.Message) {
	if s.closed.Load() {
		return
	}
	if m.Timestamp.IsZero() {
		m.Timestamp = time.Now().UTC()
	} else {
		m.Timestamp = m.Timestamp.UTC()
	}
	m.Badges = slices.Clone(m.Badges)
	m.Meta = maps.Clone(m.Meta)
	s.enqueue(writeItem{msg: &m})
}

// SaveRecording enqueues a recording snapshot for async persistence without blocking callers.
func (s *Store) SaveRecording(rec chat.Recording) {
	if s.closed.Load() {
		return
	}
	copyRec := chat.Recording{
		ID:      rec.ID,
		StartAt: rec.StartAt.UTC(),
		EndAt:   rec.EndAt.UTC(),
		Filter: chat.Filter{
			Platforms: slices.Clone(rec.Filter.Platforms),
			Channels:  slices.Clone(rec.Filter.Channels),
			Events:    slices.Clone(rec.Filter.Events),
			Users:     slices.Clone(rec.Filter.Users),
			Contains:  rec.Filter.Contains,
		},
		Done:     rec.Done,
		Messages: slices.Clone(rec.Messages),
	}
	s.enqueue(writeItem{rec: &copyRec})
}

// Dropped returns the count of queued items dropped due to queue saturation.
func (s *Store) Dropped() uint64 {
	return s.dropped.Load()
}

func (s *Store) enqueue(item writeItem) {
	if s.closed.Load() {
		return
	}
	select {
	case s.writeCh <- item:
	default:
		// Drop oldest queued item so slow disk writes never stall live chat ingestion.
		select {
		case <-s.writeCh:
			s.dropped.Add(1)
		default:
		}
		select {
		case s.writeCh <- item:
		default:
			s.dropped.Add(1)
		}
	}
}

func (s *Store) writerLoop() {
	defer close(s.doneCh)

	ticker := time.NewTicker(s.flushInterval)
	defer ticker.Stop()

	var pruneC <-chan time.Time
	if s.retentionDays > 0 {
		pruneTicker := time.NewTicker(pruneInterval)
		defer pruneTicker.Stop()
		pruneC = pruneTicker.C
	}

	batch := make([]writeItem, 0, s.batchSize)
	flush := func() {
		if len(batch) == 0 {
			return
		}
		if err := s.writeBatch(batch); err != nil {
			s.logger.Warn("sqlite batch flush failed", "count", len(batch), "err", err)
		}
		clear(batch)
		batch = batch[:0]
	}

	drainAll := func() {
		for {
			select {
			case item := <-s.writeCh:
				batch = append(batch, item)
				if len(batch) >= s.batchSize {
					flush()
				}
			default:
				flush()
				return
			}
		}
	}

	for {
		select {
		case item := <-s.writeCh:
			batch = append(batch, item)
			if len(batch) >= s.batchSize {
				flush()
			}
		case <-ticker.C:
			flush()
		case <-pruneC:
			flush()
			if err := pruneExpired(s.db, s.retentionDays, time.Now().UTC()); err != nil {
				s.logger.Warn("sqlite retention prune failed", "err", err)
			}
		case reply := <-s.flushCh:
			drainAll()
			close(reply)
		case <-s.stopCh:
			drainAll()
			return
		}
	}
}

func (s *Store) syncFlush() {
	if s.closed.Load() {
		<-s.doneCh
		return
	}
	reply := make(chan struct{})
	select {
	case s.flushCh <- reply:
	case <-s.stopCh:
		<-s.doneCh
		return
	}
	select {
	case <-reply:
	case <-s.doneCh:
	}
}

func (s *Store) writeBatch(batch []writeItem) error {
	tx, err := s.db.Begin()
	if err != nil {
		return fmt.Errorf("begin tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	var msgStmt, recStmt *sql.Stmt
	defer func() {
		if msgStmt != nil {
			_ = msgStmt.Close()
		}
		if recStmt != nil {
			_ = recStmt.Close()
		}
	}()

	nowNs := time.Now().UTC().UnixNano()
	for _, item := range batch {
		if item.msg != nil {
			if msgStmt == nil {
				msgStmt, err = tx.Prepare(insertMessageSQL)
				if err != nil {
					return fmt.Errorf("prepare insert message: %w", err)
				}
			}
			badgesJSON, err := marshalOptionalJSON(item.msg.Badges)
			if err != nil {
				return fmt.Errorf("marshal badges: %w", err)
			}
			metaJSON, err := marshalOptionalJSON(item.msg.Meta)
			if err != nil {
				return fmt.Errorf("marshal meta: %w", err)
			}
			if _, err := msgStmt.Exec(
				item.msg.ID,
				string(item.msg.Platform),
				item.msg.Channel,
				item.msg.UserID,
				item.msg.Username,
				item.msg.Text,
				string(item.msg.Event),
				item.msg.Timestamp.UTC().UnixNano(),
				badgesJSON,
				metaJSON,
			); err != nil {
				return fmt.Errorf("exec insert message: %w", err)
			}
		}
		if item.rec != nil {
			if recStmt == nil {
				recStmt, err = tx.Prepare(upsertRecSQL)
				if err != nil {
					return fmt.Errorf("prepare upsert recording: %w", err)
				}
			}
			filterJSON, err := json.Marshal(item.rec.Filter)
			if err != nil {
				return fmt.Errorf("marshal recording filter: %w", err)
			}
			msgs := item.rec.Messages
			if msgs == nil {
				msgs = []chat.Message{}
			}
			msgsJSON, err := json.Marshal(msgs)
			if err != nil {
				return fmt.Errorf("marshal recording messages: %w", err)
			}
			doneInt := 0
			if item.rec.Done {
				doneInt = 1
			}
			if _, err := recStmt.Exec(
				item.rec.ID,
				item.rec.StartAt.UTC().UnixNano(),
				item.rec.EndAt.UTC().UnixNano(),
				string(filterJSON),
				doneInt,
				string(msgsJSON),
				nowNs,
			); err != nil {
				return fmt.Errorf("exec upsert recording: %w", err)
			}
		}
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit tx: %w", err)
	}
	return nil
}

// QueryBefore returns up to limit messages matching f before beforeID (or latest when beforeID is empty),
// in chronological order (oldest-to-newest, matching chat.Hub.LatestN).
func (s *Store) QueryBefore(beforeID string, limit int, f chat.Filter) ([]chat.Message, error) {
	if limit < 0 {
		return nil, nil
	}
	s.syncFlush()

	var (
		rows *sql.Rows
		err  error
	)
	if beforeID != "" {
		var beforeSeq int64
		err = s.db.QueryRow(`SELECT seq FROM messages WHERE id = ? ORDER BY seq DESC LIMIT 1`, beforeID).Scan(&beforeSeq)
		if errors.Is(err, sql.ErrNoRows) {
			return nil, nil
		}
		if err != nil {
			return nil, fmt.Errorf("lookup cursor %q: %w", beforeID, err)
		}
		if f.IsZero() && limit > 0 {
			rows, err = s.db.Query(
				`SELECT id, platform, channel, user_id, username, text, event, ts_unix_ns, badges_json, meta_json FROM messages WHERE seq < ? ORDER BY seq DESC LIMIT ?`,
				beforeSeq, limit,
			)
		} else {
			rows, err = s.db.Query(
				`SELECT id, platform, channel, user_id, username, text, event, ts_unix_ns, badges_json, meta_json FROM messages WHERE seq < ? ORDER BY seq DESC`,
				beforeSeq,
			)
		}
	} else {
		if f.IsZero() && limit > 0 {
			rows, err = s.db.Query(
				`SELECT id, platform, channel, user_id, username, text, event, ts_unix_ns, badges_json, meta_json FROM messages ORDER BY seq DESC LIMIT ?`,
				limit,
			)
		} else {
			rows, err = s.db.Query(
				`SELECT id, platform, channel, user_id, username, text, event, ts_unix_ns, badges_json, meta_json FROM messages ORDER BY seq DESC`,
			)
		}
	}
	if err != nil {
		return nil, fmt.Errorf("query messages before %q: %w", beforeID, err)
	}
	defer func() { _ = rows.Close() }()

	var rev []chat.Message
	for rows.Next() {
		m, scanErr := scanMessage(rows)
		if scanErr != nil {
			return nil, scanErr
		}
		if !f.Matches(m) {
			continue
		}
		rev = append(rev, m)
		if limit > 0 && len(rev) >= limit {
			break
		}
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate messages: %w", err)
	}

	// Reverse descending scan into oldest-to-newest chronological order.
	for i, j := 0, len(rev)-1; i < j; i, j = i+1, j-1 {
		rev[i], rev[j] = rev[j], rev[i]
	}
	return rev, nil
}

// QueryRange returns messages matching f within the inclusive [from, to] timestamp window in chronological order.
func (s *Store) QueryRange(from, to time.Time, f chat.Filter) ([]chat.Message, error) {
	if !from.IsZero() && !to.IsZero() && from.After(to) {
		return nil, nil
	}
	s.syncFlush()

	var (
		rows *sql.Rows
		err  error
	)
	switch {
	case !from.IsZero() && !to.IsZero():
		rows, err = s.db.Query(
			`SELECT id, platform, channel, user_id, username, text, event, ts_unix_ns, badges_json, meta_json FROM messages WHERE ts_unix_ns >= ? AND ts_unix_ns <= ? ORDER BY ts_unix_ns ASC, seq ASC`,
			from.UTC().UnixNano(), to.UTC().UnixNano(),
		)
	case !from.IsZero():
		rows, err = s.db.Query(
			`SELECT id, platform, channel, user_id, username, text, event, ts_unix_ns, badges_json, meta_json FROM messages WHERE ts_unix_ns >= ? ORDER BY ts_unix_ns ASC, seq ASC`,
			from.UTC().UnixNano(),
		)
	case !to.IsZero():
		rows, err = s.db.Query(
			`SELECT id, platform, channel, user_id, username, text, event, ts_unix_ns, badges_json, meta_json FROM messages WHERE ts_unix_ns <= ? ORDER BY ts_unix_ns ASC, seq ASC`,
			to.UTC().UnixNano(),
		)
	default:
		rows, err = s.db.Query(
			`SELECT id, platform, channel, user_id, username, text, event, ts_unix_ns, badges_json, meta_json FROM messages ORDER BY ts_unix_ns ASC, seq ASC`,
		)
	}
	if err != nil {
		return nil, fmt.Errorf("query messages range: %w", err)
	}
	defer func() { _ = rows.Close() }()

	var out []chat.Message
	for rows.Next() {
		m, scanErr := scanMessage(rows)
		if scanErr != nil {
			return nil, scanErr
		}
		if !f.Matches(m) {
			continue
		}
		out = append(out, m)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate range messages: %w", err)
	}
	return out, nil
}

// GetRecording loads a persisted recording by ID.
func (s *Store) GetRecording(id string) (chat.Recording, bool, error) {
	if id == "" {
		return chat.Recording{}, false, nil
	}
	s.syncFlush()

	var (
		recID      string
		startNs    int64
		endNs      int64
		filterJSON string
		doneInt    int
		msgsJSON   string
	)
	err := s.db.QueryRow(
		`SELECT id, start_unix_ns, end_unix_ns, filter_json, done, messages_json FROM recordings WHERE id = ?`,
		id,
	).Scan(&recID, &startNs, &endNs, &filterJSON, &doneInt, &msgsJSON)
	if errors.Is(err, sql.ErrNoRows) {
		return chat.Recording{}, false, nil
	}
	if err != nil {
		return chat.Recording{}, false, fmt.Errorf("query recording %q: %w", id, err)
	}

	rec := chat.Recording{
		ID:      recID,
		StartAt: time.Unix(0, startNs).UTC(),
		EndAt:   time.Unix(0, endNs).UTC(),
		Done:    doneInt != 0,
	}
	if filterJSON != "" {
		if err := json.Unmarshal([]byte(filterJSON), &rec.Filter); err != nil {
			return chat.Recording{}, false, fmt.Errorf("unmarshal recording filter: %w", err)
		}
	}
	if msgsJSON != "" {
		if err := json.Unmarshal([]byte(msgsJSON), &rec.Messages); err != nil {
			return chat.Recording{}, false, fmt.Errorf("unmarshal recording messages: %w", err)
		}
	}
	if rec.Messages == nil {
		rec.Messages = []chat.Message{}
	}
	return rec, true, nil
}

// Close flushes all queued messages and recordings and closes the SQLite database.
func (s *Store) Close() error {
	var closeErr error
	s.closeOnce.Do(func() {
		s.closed.Store(true)
		close(s.stopCh)
		<-s.doneCh
		closeErr = s.db.Close()
	})
	return closeErr
}

func pruneExpired(db *sql.DB, retentionDays int, now time.Time) error {
	if retentionDays <= 0 {
		return nil
	}
	cutoff := now.Add(-time.Duration(retentionDays) * 24 * time.Hour).UnixNano()
	if _, err := db.Exec(`DELETE FROM messages WHERE ts_unix_ns < ?`, cutoff); err != nil {
		return fmt.Errorf("delete expired messages: %w", err)
	}
	if _, err := db.Exec(`DELETE FROM recordings WHERE created_unix_ns < ?`, cutoff); err != nil {
		return fmt.Errorf("delete expired recordings: %w", err)
	}
	return nil
}

func scanMessage(rows *sql.Rows) (chat.Message, error) {
	var (
		m          chat.Message
		platform   string
		event      string
		tsNs       int64
		badgesJSON string
		metaJSON   string
	)
	if err := rows.Scan(
		&m.ID,
		&platform,
		&m.Channel,
		&m.UserID,
		&m.Username,
		&m.Text,
		&event,
		&tsNs,
		&badgesJSON,
		&metaJSON,
	); err != nil {
		return chat.Message{}, fmt.Errorf("scan message row: %w", err)
	}
	m.Platform = chat.Platform(platform)
	m.Event = chat.EventType(event)
	m.Timestamp = time.Unix(0, tsNs).UTC()
	if badgesJSON != "" {
		if err := json.Unmarshal([]byte(badgesJSON), &m.Badges); err != nil {
			return chat.Message{}, fmt.Errorf("unmarshal badges: %w", err)
		}
	}
	if metaJSON != "" {
		if err := json.Unmarshal([]byte(metaJSON), &m.Meta); err != nil {
			return chat.Message{}, fmt.Errorf("unmarshal meta: %w", err)
		}
	}
	return m, nil
}

func marshalOptionalJSON[T any](v T) (string, error) {
	raw, err := json.Marshal(v)
	if err != nil {
		return "", err
	}
	s := string(raw)
	if s == "null" {
		return "", nil
	}
	return s, nil
}
