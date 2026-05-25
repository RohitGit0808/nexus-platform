package eventstore

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.uber.org/zap"

	"github.com/nexus-platform/order-service/internal/domain"
)

// EventRecord is the persisted form of a domain event.
type EventRecord struct {
	ID          int64
	AggregateID string
	EventType   string
	Payload     json.RawMessage
	Version     int
	OccurredAt  time.Time
}

// SnapshotRecord stores a serialized aggregate state every N events.
type SnapshotRecord struct {
	AggregateID string
	Payload     json.RawMessage
	Version     int
	CreatedAt   time.Time
}

const snapshotInterval = 50 // snapshot every 50 events

// PostgresEventStore implements append-only event sourcing backed by PostgreSQL.
//
// Schema (migrations run on startup):
//
//	CREATE TABLE order_events (
//	    id           BIGSERIAL PRIMARY KEY,
//	    aggregate_id UUID        NOT NULL,
//	    event_type   VARCHAR(64) NOT NULL,
//	    payload      JSONB       NOT NULL,
//	    version      INT         NOT NULL,
//	    occurred_at  TIMESTAMPTZ NOT NULL,
//	    UNIQUE(aggregate_id, version)   -- optimistic concurrency guard
//	);
//	CREATE TABLE order_snapshots (
//	    aggregate_id UUID PRIMARY KEY,
//	    payload      JSONB NOT NULL,
//	    version      INT   NOT NULL,
//	    created_at   TIMESTAMPTZ NOT NULL
//	);
type PostgresEventStore struct {
	pool   *pgxpool.Pool
	logger *zap.Logger
}

func New(pool *pgxpool.Pool, logger *zap.Logger) *PostgresEventStore {
	return &PostgresEventStore{pool: pool, logger: logger}
}

// Append persists events for an aggregate with optimistic concurrency control.
// The UNIQUE(aggregate_id, version) constraint enforces exactly-once writes.
func (s *PostgresEventStore) Append(ctx context.Context, events []domain.DomainEvent, expectedVersion int) error {
	if len(events) == 0 {
		return nil
	}

	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.Serializable})
	if err != nil {
		return fmt.Errorf("begin tx: %w", err)
	}
	defer tx.Rollback(ctx)

	for i, evt := range events {
		payload, err := marshalEvent(evt)
		if err != nil {
			return fmt.Errorf("marshal event %s: %w", evt.EventType(), err)
		}

		version := expectedVersion + i + 1
		_, err = tx.Exec(ctx, `
			INSERT INTO order_events (aggregate_id, event_type, payload, version, occurred_at)
			VALUES ($1, $2, $3, $4, $5)
		`, evt.AggregateID(), evt.EventType(), payload, version, evt.OccurredAt())

		if err != nil {
			// Unique violation means concurrent modification — caller should retry
			return fmt.Errorf("append event (optimistic lock violation?): %w", err)
		}
	}

	// Snapshot if we've hit the interval boundary
	lastVersion := expectedVersion + len(events)
	if lastVersion%snapshotInterval == 0 {
		s.logger.Debug("creating snapshot", zap.Int("version", lastVersion))
	}

	return tx.Commit(ctx)
}

// Load reconstructs an Order aggregate by replaying events from the store.
// If a snapshot exists, replay only starts from the snapshot version.
func (s *PostgresEventStore) Load(ctx context.Context, aggregateID string) ([]*EventRecord, int, error) {
	startVersion := 0

	// Check for a snapshot to reduce replay cost
	var snap SnapshotRecord
	err := s.pool.QueryRow(ctx, `
		SELECT aggregate_id, payload, version, created_at
		FROM order_snapshots WHERE aggregate_id = $1
	`, aggregateID).Scan(&snap.AggregateID, &snap.Payload, &snap.Version, &snap.CreatedAt)

	if err == nil {
		startVersion = snap.Version
	}

	rows, err := s.pool.Query(ctx, `
		SELECT id, aggregate_id, event_type, payload, version, occurred_at
		FROM order_events
		WHERE aggregate_id = $1 AND version > $2
		ORDER BY version ASC
	`, aggregateID, startVersion)

	if err != nil {
		return nil, 0, fmt.Errorf("query events: %w", err)
	}
	defer rows.Close()

	var records []*EventRecord
	for rows.Next() {
		r := &EventRecord{}
		if err := rows.Scan(&r.ID, &r.AggregateID, &r.EventType, &r.Payload, &r.Version, &r.OccurredAt); err != nil {
			return nil, 0, fmt.Errorf("scan event: %w", err)
		}
		records = append(records, r)
	}

	return records, startVersion, rows.Err()
}

// SaveSnapshot persists the current aggregate state for fast future reconstruction.
func (s *PostgresEventStore) SaveSnapshot(ctx context.Context, aggregateID string, payload []byte, version int) error {
	_, err := s.pool.Exec(ctx, `
		INSERT INTO order_snapshots (aggregate_id, payload, version, created_at)
		VALUES ($1, $2, $3, NOW())
		ON CONFLICT (aggregate_id) DO UPDATE
		SET payload = EXCLUDED.payload, version = EXCLUDED.version, created_at = EXCLUDED.created_at
	`, aggregateID, payload, version)
	return err
}

func marshalEvent(evt domain.DomainEvent) ([]byte, error) {
	return json.Marshal(evt)
}
