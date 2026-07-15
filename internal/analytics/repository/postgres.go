package repository

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type EventRecord struct {
	StreamID  string
	ViewerID  string
	Timestamp int64
}

type EventStore struct {
	pool *pgxpool.Pool
}

func NewEventStore(pool *pgxpool.Pool) *EventStore {
	return &EventStore{pool: pool}
}

func (s *EventStore) Migrate(ctx context.Context) error {
	query := `
	CREATE TABLE IF NOT EXISTS viewer_events (
		id          BIGSERIAL PRIMARY KEY,
		stream_id   TEXT NOT NULL,
		viewer_id   TEXT NOT NULL,
		event_time  TIMESTAMPTZ NOT NULL,
		created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
	);

	CREATE INDEX IF NOT EXISTS idx_viewer_events_stream_time
		ON viewer_events (stream_id, event_time DESC);
	`
	_, err := s.pool.Exec(ctx, query)
	return err
}

func (s *EventStore) InsertBatch(ctx context.Context, events []EventRecord) error {
	if len(events) == 0 {
		return nil
	}

	rows := make([][]any, len(events))
	for i, e := range events {
		rows[i] = []any{e.StreamID, e.ViewerID, time.UnixMilli(e.Timestamp)}
	}

	_, err := s.pool.CopyFrom(
		ctx,
		pgx.Identifier{"viewer_events"},
		[]string{"stream_id", "viewer_id", "event_time"},
		pgx.CopyFromRows(rows),
	)
	if err != nil {
		return fmt.Errorf("copy from: %w", err)
	}

	return nil
}
