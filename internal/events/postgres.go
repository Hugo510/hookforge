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
		INSERT INTO events (id, tenant_id, type, data, status, created_at)
		VALUES ($1, $2, $3, $4, $5, $6)
	`, event.ID, event.TenantID, event.Type, event.Data, event.Status, event.CreatedAt)
	if err != nil {
		return fmt.Errorf("insert event: %w", err)
	}
	return nil
}

func (s *PostgresStore) Get(ctx context.Context, tenantID, id string) (Event, bool, error) {
	var event Event
	var data []byte
	err := s.db.QueryRowContext(ctx, `
		SELECT id, tenant_id, type, data, status, created_at
		FROM events
		WHERE tenant_id = $1 AND id = $2
	`, tenantID, id).Scan(&event.ID, &event.TenantID, &event.Type, &data, &event.Status, &event.CreatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return Event{}, false, nil
	}
	if err != nil {
		return Event{}, false, fmt.Errorf("select event: %w", err)
	}
	event.Data = data
	return event, true, nil
}

func (s *PostgresStore) CreateIdempotent(ctx context.Context, event Event, key, requestHash string) (Event, bool, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return Event{}, false, fmt.Errorf("begin idempotent event transaction: %w", err)
	}
	defer tx.Rollback()

	var existingHash, existingEventID string
	err = tx.QueryRowContext(ctx, `
		SELECT request_hash, event_id
		FROM idempotency_keys
		WHERE tenant_id = $1 AND idempotency_key = $2
		FOR UPDATE
	`, event.TenantID, key).Scan(&existingHash, &existingEventID)
	if err == nil {
		if existingHash != requestHash {
			return Event{}, false, ErrIdempotencyConflict
		}
		existing, found, err := s.getInTransaction(ctx, tx, event.TenantID, existingEventID)
		if err != nil {
			return Event{}, false, err
		}
		if !found {
			return Event{}, false, fmt.Errorf("idempotency event %q not found", existingEventID)
		}
		if err := tx.Commit(); err != nil {
			return Event{}, false, fmt.Errorf("commit idempotent replay: %w", err)
		}
		return existing, false, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return Event{}, false, fmt.Errorf("lookup idempotency key: %w", err)
	}

	if _, err := tx.ExecContext(ctx, `
		INSERT INTO events (id, tenant_id, type, data, status, created_at)
		VALUES ($1, $2, $3, $4, $5, $6)
	`, event.ID, event.TenantID, event.Type, event.Data, event.Status, event.CreatedAt); err != nil {
		return Event{}, false, fmt.Errorf("insert idempotent event: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO idempotency_keys (tenant_id, idempotency_key, request_hash, event_id)
		VALUES ($1, $2, $3, $4)
	`, event.TenantID, key, requestHash, event.ID); err != nil {
		return Event{}, false, fmt.Errorf("insert idempotency key: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return Event{}, false, fmt.Errorf("commit idempotent event: %w", err)
	}
	return event, true, nil
}

func (s *PostgresStore) getInTransaction(ctx context.Context, tx *sql.Tx, tenantID, id string) (Event, bool, error) {
	var event Event
	var data []byte
	err := tx.QueryRowContext(ctx, `
		SELECT id, tenant_id, type, data, status, created_at
		FROM events
		WHERE tenant_id = $1 AND id = $2
	`, tenantID, id).Scan(&event.ID, &event.TenantID, &event.Type, &data, &event.Status, &event.CreatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return Event{}, false, nil
	}
	if err != nil {
		return Event{}, false, fmt.Errorf("select idempotent event: %w", err)
	}
	event.Data = data
	return event, true, nil
}
