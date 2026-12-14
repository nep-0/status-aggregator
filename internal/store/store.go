// Package store persists current status reports and snapshots in SQLite.
package store

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json/v2"
	"errors"
	"fmt"
	"sort"
	"time"

	_ "modernc.org/sqlite"
)

const defaultRetention = 24 * time.Hour

var (
	// ErrSequenceConflict indicates that a report's sequence is not newer than
	// the latest report for its identity.
	ErrSequenceConflict = errors.New("sequence conflict")
	// ErrMessageConflict indicates that a message ID was already used for a
	// different report.
	ErrMessageConflict = errors.New("message ID conflict")
)

// Source identifies the producer of a report or snapshot item.
type Source struct {
	ID    string `json:"id"`
	Label string `json:"label,omitempty"`
}

// Entity identifies an optional producer entity.
type Entity struct {
	ID    string `json:"id"`
	Type  string `json:"type"`
	Label string `json:"label,omitempty"`
}

// Status describes the condition and producer-defined state of a report.
type Status struct {
	Condition string `json:"condition"`
	State     string `json:"state"`
	SinceMS   *int64 `json:"since_ms,omitempty"`
}

// Progress contains optional progress information for a report.
type Progress struct {
	Current float64 `json:"current"`
	Total   float64 `json:"total"`
	Unit    string  `json:"unit"`
}

// Report is a producer status report accepted by the store.
type Report struct {
	Schema    string         `json:"schema"`
	Version   int            `json:"version"`
	MessageID string         `json:"message_id"`
	Stream    string         `json:"stream"`
	Source    Source         `json:"source"`
	Entity    *Entity        `json:"entity,omitempty"`
	Sequence  int64          `json:"sequence"`
	SentAtMS  int64          `json:"sent_at_ms"`
	LeaseMS   int64          `json:"lease_ms"`
	Status    Status         `json:"status"`
	Summary   string         `json:"summary,omitempty"`
	Progress  *Progress      `json:"progress,omitempty"`
	Data      map[string]any `json:"data,omitempty"`
}

// AcceptResult describes the result of accepting a report. Duplicate retries
// set Duplicate and do not create another outbox item.
type AcceptResult struct {
	Accepted  bool
	Duplicate bool
	Stream    string
	Revision  int64
	OutboxID  int64
}

// OutboxItem is a complete snapshot ready to publish. Payload is JSON matching
// status-snapshot-v1.schema.json.
type OutboxItem struct {
	ID       int64
	Stream   string
	Revision int64
	Payload  []byte
}

// Store is a SQLite-backed report store. A Store is safe for use by concurrent
// callers; writes are serialized by the SQLite connection and transactions.
type Store struct {
	db *sql.DB
}

// Open opens or creates a SQLite store at path and applies its schema.
func Open(path string) (*Store, error) {
	db, err := sql.Open("sqlite", path)
	if err != nil {
		return nil, fmt.Errorf("open sqlite store: %w", err)
	}
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)
	if _, err := db.Exec(`PRAGMA busy_timeout = 5000`); err != nil {
		db.Close()
		return nil, fmt.Errorf("configure sqlite store: %w", err)
	}
	if _, err := db.Exec(schemaSQL); err != nil {
		db.Close()
		return nil, fmt.Errorf("create store schema: %w", err)
	}
	return &Store{db: db}, nil
}

const schemaSQL = `
CREATE TABLE IF NOT EXISTS streams (
    name TEXT PRIMARY KEY,
    revision INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS reports (
    stream TEXT NOT NULL,
    source_id TEXT NOT NULL,
    entity_id TEXT NOT NULL DEFAULT '',
    source_label TEXT NOT NULL DEFAULT '',
    entity_type TEXT NOT NULL DEFAULT '',
    entity_label TEXT NOT NULL DEFAULT '',
    sequence INTEGER NOT NULL,
    message_id TEXT NOT NULL,
    sent_at_ms INTEGER NOT NULL,
    lease_ms INTEGER NOT NULL,
    received_at_ms INTEGER NOT NULL,
    expires_at_ms INTEGER NOT NULL,
    status_json BLOB NOT NULL,
    summary TEXT NOT NULL DEFAULT '',
    progress_json BLOB,
    data_json BLOB,
    PRIMARY KEY (stream, source_id, entity_id)
);
CREATE INDEX IF NOT EXISTS reports_expiry ON reports (expires_at_ms);
CREATE TABLE IF NOT EXISTS messages (
    message_id TEXT PRIMARY KEY,
    stream TEXT NOT NULL,
    source_id TEXT NOT NULL,
    entity_id TEXT NOT NULL,
    sequence INTEGER NOT NULL,
    payload_hash BLOB NOT NULL,
    revision INTEGER NOT NULL,
    accepted_at_ms INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS messages_identity ON messages (stream, source_id, entity_id, sequence);
CREATE TABLE IF NOT EXISTS outbox (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    stream TEXT NOT NULL,
    revision INTEGER NOT NULL,
    payload BLOB NOT NULL,
    created_at_ms INTEGER NOT NULL
);
`

// Accept stores report in one transaction and enqueues the resulting complete
// stream snapshot in the same transaction. receivedAt is used for lease expiry
// and snapshot timestamps; producer sent_at_ms does not affect freshness.
func (s *Store) Accept(ctx context.Context, report Report, receivedAt time.Time, retention time.Duration) (AcceptResult, error) {
	if s == nil || s.db == nil {
		return AcceptResult{}, errors.New("nil store")
	}
	if retention == 0 {
		retention = defaultRetention
	}
	if retention < 0 {
		return AcceptResult{}, errors.New("retention must not be negative")
	}
	if report.MessageID == "" || report.Stream == "" || report.Source.ID == "" {
		return AcceptResult{}, errors.New("report message_id, stream, and source.id are required")
	}
	if report.Sequence < 0 || report.LeaseMS < 1 {
		return AcceptResult{}, errors.New("report sequence and lease_ms are invalid")
	}

	encoded, err := json.Marshal(report)
	if err != nil {
		return AcceptResult{}, fmt.Errorf("encode report: %w", err)
	}
	hash := sha256.Sum256(encoded)
	nowMS := receivedAt.UnixMilli()
	entityID := ""
	entityType, entityLabel := "", ""
	if report.Entity != nil {
		entityID, entityType, entityLabel = report.Entity.ID, report.Entity.Type, report.Entity.Label
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return AcceptResult{}, fmt.Errorf("begin accept transaction: %w", err)
	}
	defer tx.Rollback()

	var oldHash []byte
	var oldRevision int64
	err = tx.QueryRowContext(ctx, `SELECT payload_hash, revision FROM messages WHERE message_id = ?`, report.MessageID).Scan(&oldHash, &oldRevision)
	if err == nil {
		if string(oldHash) != string(hash[:]) {
			return AcceptResult{}, ErrMessageConflict
		}
		if err := tx.Commit(); err != nil {
			return AcceptResult{}, fmt.Errorf("commit duplicate report: %w", err)
		}
		return AcceptResult{Accepted: true, Duplicate: true, Stream: report.Stream, Revision: oldRevision}, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return AcceptResult{}, fmt.Errorf("look up message: %w", err)
	}

	// Mark newly expired reports stale and remove rows beyond retention before
	// building this stream's snapshot.
	cutoff := nowMS - retention.Milliseconds()
	if _, err := pruneStream(ctx, tx, report.Stream, nowMS, cutoff); err != nil {
		return AcceptResult{}, err
	}

	var currentSequence int64
	err = tx.QueryRowContext(ctx, `SELECT sequence FROM reports WHERE stream = ? AND source_id = ? AND entity_id = ?`, report.Stream, report.Source.ID, entityID).Scan(&currentSequence)
	if err == nil && report.Sequence <= currentSequence {
		return AcceptResult{}, ErrSequenceConflict
	}
	if !errors.Is(err, sql.ErrNoRows) && err != nil {
		return AcceptResult{}, fmt.Errorf("look up current report: %w", err)
	}
	// A deleted current report still has a sequence history. This preserves
	// monotonicity across retention cleanup.
	var historicalSequence int64
	err = tx.QueryRowContext(ctx, `SELECT COALESCE(MAX(sequence), -1) FROM messages WHERE stream = ? AND source_id = ? AND entity_id = ?`, report.Stream, report.Source.ID, entityID).Scan(&historicalSequence)
	if err != nil {
		return AcceptResult{}, fmt.Errorf("look up report history: %w", err)
	}
	if report.Sequence <= historicalSequence {
		return AcceptResult{}, ErrSequenceConflict
	}

	statusJSON, err := json.Marshal(report.Status)
	if err != nil {
		return AcceptResult{}, fmt.Errorf("encode report status: %w", err)
	}
	var progressJSON []byte
	if report.Progress != nil {
		progressJSON, err = json.Marshal(report.Progress)
		if err != nil {
			return AcceptResult{}, fmt.Errorf("encode report progress: %w", err)
		}
	}
	var dataJSON []byte
	if report.Data != nil {
		dataJSON, err = json.Marshal(report.Data)
		if err != nil {
			return AcceptResult{}, fmt.Errorf("encode report data: %w", err)
		}
	}
	expires := nowMS + report.LeaseMS
	_, err = tx.ExecContext(ctx, `
INSERT INTO reports (stream, source_id, entity_id, source_label, entity_type, entity_label, sequence, message_id, sent_at_ms, lease_ms, received_at_ms, expires_at_ms, status_json, summary, progress_json, data_json)
VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT(stream, source_id, entity_id) DO UPDATE SET
 source_label=excluded.source_label, entity_type=excluded.entity_type, entity_label=excluded.entity_label,
 sequence=excluded.sequence, message_id=excluded.message_id, sent_at_ms=excluded.sent_at_ms,
 lease_ms=excluded.lease_ms, received_at_ms=excluded.received_at_ms, expires_at_ms=excluded.expires_at_ms,
 status_json=excluded.status_json, summary=excluded.summary, progress_json=excluded.progress_json, data_json=excluded.data_json`,
		report.Stream, report.Source.ID, entityID, report.Source.Label, entityType, entityLabel, report.Sequence, report.MessageID,
		report.SentAtMS, report.LeaseMS, nowMS, expires, statusJSON, report.Summary, progressJSON, dataJSON)
	if err != nil {
		return AcceptResult{}, fmt.Errorf("store report: %w", err)
	}

	var revision int64
	err = tx.QueryRowContext(ctx, `SELECT revision FROM streams WHERE name = ?`, report.Stream).Scan(&revision)
	if errors.Is(err, sql.ErrNoRows) {
		revision = 0
		if _, err := tx.ExecContext(ctx, `INSERT INTO streams (name, revision) VALUES (?, 0)`, report.Stream); err != nil {
			return AcceptResult{}, fmt.Errorf("create stream: %w", err)
		}
	} else if err != nil {
		return AcceptResult{}, fmt.Errorf("look up stream revision: %w", err)
	}
	revision++
	if _, err := tx.ExecContext(ctx, `UPDATE streams SET revision = ? WHERE name = ?`, revision, report.Stream); err != nil {
		return AcceptResult{}, fmt.Errorf("update stream revision: %w", err)
	}
	items, err := loadItems(ctx, tx, report.Stream, nowMS)
	if err != nil {
		return AcceptResult{}, err
	}
	snapshot := snapshot{Schema: "status.snapshot", Version: 1, Stream: report.Stream, Revision: revision, GeneratedAtMS: nowMS, Items: items}
	payload, err := json.Marshal(snapshot)
	if err != nil {
		return AcceptResult{}, fmt.Errorf("encode snapshot: %w", err)
	}
	// Keep only the newest pending snapshot for each stream. A complete newer
	// snapshot supersedes older unpublished snapshots for the same stream.
	if _, err := tx.ExecContext(ctx, `DELETE FROM outbox WHERE stream = ?`, report.Stream); err != nil {
		return AcceptResult{}, fmt.Errorf("coalesce snapshots: %w", err)
	}
	res, err := tx.ExecContext(ctx, `INSERT INTO outbox (stream, revision, payload, created_at_ms) VALUES (?, ?, ?, ?)`, report.Stream, revision, payload, nowMS)
	if err != nil {
		return AcceptResult{}, fmt.Errorf("enqueue snapshot: %w", err)
	}
	outboxID, err := res.LastInsertId()
	if err != nil {
		return AcceptResult{}, fmt.Errorf("read outbox ID: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO messages (message_id, stream, source_id, entity_id, sequence, payload_hash, revision, accepted_at_ms) VALUES (?, ?, ?, ?, ?, ?, ?, ?)`, report.MessageID, report.Stream, report.Source.ID, entityID, report.Sequence, hash[:], revision, nowMS); err != nil {
		return AcceptResult{}, fmt.Errorf("store message: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return AcceptResult{}, fmt.Errorf("commit accepted report: %w", err)
	}
	return AcceptResult{Accepted: true, Stream: report.Stream, Revision: revision, OutboxID: outboxID}, nil
}

type snapshot struct {
	Schema        string `json:"schema"`
	Version       int    `json:"version"`
	Stream        string `json:"stream"`
	Revision      int64  `json:"revision"`
	GeneratedAtMS int64  `json:"generated_at_ms"`
	Items         []item `json:"items"`
}

type item struct {
	Source       Source         `json:"source"`
	Entity       *Entity        `json:"entity,omitempty"`
	Status       Status         `json:"status"`
	Summary      string         `json:"summary,omitempty"`
	Progress     *Progress      `json:"progress,omitempty"`
	ReportedAtMS int64          `json:"reported_at_ms"`
	ExpiresAtMS  int64          `json:"expires_at_ms"`
	Data         map[string]any `json:"data,omitempty"`
}

func loadItems(ctx context.Context, tx *sql.Tx, stream string, nowMS int64) ([]item, error) {
	rows, err := tx.QueryContext(ctx, `SELECT source_id, source_label, entity_id, entity_type, entity_label, sent_at_ms, expires_at_ms, status_json, summary, progress_json, data_json FROM reports WHERE stream = ?`, stream)
	if err != nil {
		return nil, fmt.Errorf("load current reports: %w", err)
	}
	defer rows.Close()
	items := make([]item, 0)
	for rows.Next() {
		var sourceID, sourceLabel, entityID, entityType, entityLabel, summary string
		var reportedAt, expiresAt int64
		var statusJSON, progressJSON, dataJSON []byte
		if err := rows.Scan(&sourceID, &sourceLabel, &entityID, &entityType, &entityLabel, &reportedAt, &expiresAt, &statusJSON, &summary, &progressJSON, &dataJSON); err != nil {
			return nil, fmt.Errorf("scan current report: %w", err)
		}
		var status Status
		if err := json.Unmarshal(statusJSON, &status); err != nil {
			return nil, fmt.Errorf("decode report status: %w", err)
		}
		var progress *Progress
		if len(progressJSON) > 0 {
			progress = new(Progress)
			if err := json.Unmarshal(progressJSON, progress); err != nil {
				return nil, fmt.Errorf("decode report progress: %w", err)
			}
		}
		var data map[string]any
		if len(dataJSON) > 0 {
			if err := json.Unmarshal(dataJSON, &data); err != nil {
				return nil, fmt.Errorf("decode report data: %w", err)
			}
		}
		var entity *Entity
		if entityID != "" {
			entity = &Entity{ID: entityID, Type: entityType, Label: entityLabel}
		}
		if expiresAt <= nowMS {
			status.Condition = "unknown"
			status.State = "stale"
		}
		items = append(items, item{Source: Source{ID: sourceID, Label: sourceLabel}, Entity: entity, Status: status, Summary: summary, Progress: progress, ReportedAtMS: reportedAt, ExpiresAtMS: expiresAt, Data: data})
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate current reports: %w", err)
	}
	sort.Slice(items, func(i, j int) bool {
		if items[i].Source.ID != items[j].Source.ID {
			return items[i].Source.ID < items[j].Source.ID
		}
		left, right := "", ""
		if items[i].Entity != nil {
			left = items[i].Entity.ID
		}
		if items[j].Entity != nil {
			right = items[j].Entity.ID
		}
		return left < right
	})
	return items, nil
}

// NextOutbox returns the oldest unpublished snapshot, or nil when the outbox is empty.
func (s *Store) NextOutbox(ctx context.Context) (*OutboxItem, error) {
	var item OutboxItem
	err := s.db.QueryRowContext(ctx, `SELECT id, stream, revision, payload FROM outbox ORDER BY id LIMIT 1`).Scan(&item.ID, &item.Stream, &item.Revision, &item.Payload)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read outbox: %w", err)
	}
	return &item, nil
}

// MarkPublished removes an outbox item after successful publication.
func (s *Store) MarkPublished(ctx context.Context, id int64) error {
	if _, err := s.db.ExecContext(ctx, `DELETE FROM outbox WHERE id = ?`, id); err != nil {
		return fmt.Errorf("mark outbox item published: %w", err)
	}
	return nil
}

// Ready verifies that the SQLite database is reachable.
func (s *Store) Ready(ctx context.Context) error {
	if s == nil || s.db == nil {
		return errors.New("nil store")
	}
	if err := s.db.PingContext(ctx); err != nil {
		return fmt.Errorf("ping sqlite store: %w", err)
	}
	return nil
}

// Prune expires reports and removes reports that have exceeded retention. For
// every stream whose snapshot changes, Prune atomically increments its
// revision and enqueues a complete snapshot. now is the aggregator clock.
func (s *Store) Prune(ctx context.Context, now time.Time, retention time.Duration) error {
	if s == nil || s.db == nil {
		return errors.New("nil store")
	}
	if retention == 0 {
		retention = defaultRetention
	}
	if retention < 0 {
		return errors.New("retention must not be negative")
	}
	nowMS := now.UnixMilli()
	cutoff := nowMS - retention.Milliseconds()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin prune transaction: %w", err)
	}
	defer tx.Rollback()

	rows, err := tx.QueryContext(ctx, `SELECT DISTINCT stream FROM reports`)
	if err != nil {
		return fmt.Errorf("list report streams: %w", err)
	}
	var streams []string
	for rows.Next() {
		var stream string
		if err := rows.Scan(&stream); err != nil {
			rows.Close()
			return fmt.Errorf("scan report stream: %w", err)
		}
		streams = append(streams, stream)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return fmt.Errorf("iterate report streams: %w", err)
	}
	rows.Close()

	for _, stream := range streams {
		changed, err := pruneStream(ctx, tx, stream, nowMS, cutoff)
		if err != nil {
			return err
		}
		if !changed {
			continue
		}
		var revision int64
		if err := tx.QueryRowContext(ctx, `SELECT revision FROM streams WHERE name = ?`, stream).Scan(&revision); err != nil {
			if !errors.Is(err, sql.ErrNoRows) {
				return fmt.Errorf("look up stream revision: %w", err)
			}
			if _, err := tx.ExecContext(ctx, `INSERT INTO streams (name, revision) VALUES (?, 0)`, stream); err != nil {
				return fmt.Errorf("create stream: %w", err)
			}
		}
		if err := tx.QueryRowContext(ctx, `SELECT revision FROM streams WHERE name = ?`, stream).Scan(&revision); err != nil {
			return fmt.Errorf("read stream revision: %w", err)
		}
		revision++
		if _, err := tx.ExecContext(ctx, `UPDATE streams SET revision = ? WHERE name = ?`, revision, stream); err != nil {
			return fmt.Errorf("update stream revision: %w", err)
		}
		items, err := loadItems(ctx, tx, stream, nowMS)
		if err != nil {
			return err
		}
		payload, err := json.Marshal(snapshot{Schema: "status.snapshot", Version: 1, Stream: stream, Revision: revision, GeneratedAtMS: nowMS, Items: items})
		if err != nil {
			return fmt.Errorf("encode pruned snapshot: %w", err)
		}
		if _, err := tx.ExecContext(ctx, `DELETE FROM outbox WHERE stream = ?`, stream); err != nil {
			return fmt.Errorf("coalesce pruned snapshots: %w", err)
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO outbox (stream, revision, payload, created_at_ms) VALUES (?, ?, ?, ?)`, stream, revision, payload, nowMS); err != nil {
			return fmt.Errorf("enqueue pruned snapshot: %w", err)
		}
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit prune transaction: %w", err)
	}
	return nil
}

func pruneStream(ctx context.Context, tx *sql.Tx, stream string, nowMS, cutoff int64) (bool, error) {
	rows, err := tx.QueryContext(ctx, `SELECT source_id, entity_id, expires_at_ms, status_json FROM reports WHERE stream = ? AND expires_at_ms <= ?`, stream, nowMS)
	if err != nil {
		return false, fmt.Errorf("load expired reports: %w", err)
	}
	var staleKeys [][2]string
	for rows.Next() {
		var sourceID, entityID string
		var expiresAt int64
		var statusJSON []byte
		if err := rows.Scan(&sourceID, &entityID, &expiresAt, &statusJSON); err != nil {
			rows.Close()
			return false, fmt.Errorf("scan expired report: %w", err)
		}
		if expiresAt > cutoff {
			var status Status
			if err := json.Unmarshal(statusJSON, &status); err != nil {
				rows.Close()
				return false, fmt.Errorf("decode expired status: %w", err)
			}
			if status.Condition != "unknown" || status.State != "stale" {
				staleKeys = append(staleKeys, [2]string{sourceID, entityID})
			}
		}
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return false, fmt.Errorf("iterate expired reports: %w", err)
	}
	rows.Close()
	changed := len(staleKeys) > 0
	for _, key := range staleKeys {
		var statusJSON []byte
		if err := tx.QueryRowContext(ctx, `SELECT status_json FROM reports WHERE stream = ? AND source_id = ? AND entity_id = ?`, stream, key[0], key[1]).Scan(&statusJSON); err != nil {
			return false, fmt.Errorf("reload expired status: %w", err)
		}
		var status Status
		if err := json.Unmarshal(statusJSON, &status); err != nil {
			return false, fmt.Errorf("decode expired status: %w", err)
		}
		status.Condition = "unknown"
		status.State = "stale"
		statusJSON, err = json.Marshal(status)
		if err != nil {
			return false, fmt.Errorf("encode stale status: %w", err)
		}
		if _, err := tx.ExecContext(ctx, `UPDATE reports SET status_json = ? WHERE stream = ? AND source_id = ? AND entity_id = ?`, statusJSON, stream, key[0], key[1]); err != nil {
			return false, fmt.Errorf("mark report stale: %w", err)
		}
	}
	result, err := tx.ExecContext(ctx, `DELETE FROM reports WHERE stream = ? AND expires_at_ms <= ?`, stream, cutoff)
	if err != nil {
		return false, fmt.Errorf("prune reports: %w", err)
	}
	removed, err := result.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("count pruned reports: %w", err)
	}
	return changed || removed > 0, nil
}

// Close closes the underlying SQLite database.
func (s *Store) Close() error {
	if s == nil || s.db == nil {
		return nil
	}
	return s.db.Close()
}
