package events

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	_ "github.com/jackc/pgx/v5/stdlib"
)

// PostgresStore persists events in PostgreSQL through database/sql.
type PostgresStore struct {
	db *sql.DB
}

func NewPostgresStore(db *sql.DB) *PostgresStore {
	return &PostgresStore{db: db}
}

func (s *PostgresStore) Create(ctx context.Context, event Event) error {
	_, err := s.db.ExecContext(ctx, `
		INSERT INTO events (id, type, data, status, created_at)
		VALUES ($1, $2, $3, $4, $5)
	`, event.ID, event.Type, event.Data, event.Status, event.CreatedAt)
	if err != nil {
		return fmt.Errorf("insert event: %w", err)
	}
	return nil
}

func (s *PostgresStore) Get(ctx context.Context, id string) (Event, bool, error) {
	var event Event
	var data []byte
	err := s.db.QueryRowContext(ctx, `
		SELECT id, type, data, status, created_at
		FROM events
		WHERE id = $1
	`, id).Scan(&event.ID, &event.Type, &data, &event.Status, &event.CreatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return Event{}, false, nil
	}
	if err != nil {
		return Event{}, false, fmt.Errorf("select event: %w", err)
	}
	event.Data = data
	return event, true, nil
}
