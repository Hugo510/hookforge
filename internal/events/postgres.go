package events

import (
	"context"
	"database/sql"
	"encoding/json"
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

func (s *PostgresStore) CreateWithOutbox(ctx context.Context, event Event) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin event outbox transaction: %w", err)
	}
	defer tx.Rollback()
	if err := insertEvent(ctx, tx, event); err != nil {
		return err
	}
	if err := insertOutboxDeliveries(ctx, tx, event); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit event outbox transaction: %w", err)
	}
	return nil
}

func (s *PostgresStore) CreateDestination(ctx context.Context, destination Destination) error {
	if err := ValidateDestination(destination); err != nil {
		return err
	}
	types, err := json.Marshal(append([]string{}, destination.EventTypes...))
	if err != nil {
		return err
	}
	_, err = s.db.ExecContext(ctx, `
		INSERT INTO webhook_destinations (id, tenant_id, name, url, enabled, created_at,event_types)
		VALUES ($1, $2, $3, $4, $5, $6,$7::jsonb)
	`, destination.ID, destination.TenantID, destination.Name, destination.URL, destination.Enabled, destination.CreatedAt, string(types))
	if err != nil {
		return fmt.Errorf("insert webhook destination: %w", err)
	}
	return nil
}

func (s *PostgresStore) ListDestinations(ctx context.Context, tenantID string) ([]Destination, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT id, tenant_id, name, url, enabled, created_at,event_types
		FROM webhook_destinations
		WHERE tenant_id = $1
		ORDER BY created_at ASC, id ASC
	`, tenantID)
	if err != nil {
		return nil, fmt.Errorf("list webhook destinations: %w", err)
	}
	defer rows.Close()
	destinations := make([]Destination, 0)
	for rows.Next() {
		var destination Destination
		var types []byte
		if err := rows.Scan(&destination.ID, &destination.TenantID, &destination.Name, &destination.URL, &destination.Enabled, &destination.CreatedAt, &types); err != nil {
			return nil, fmt.Errorf("scan webhook destination: %w", err)
		}
		if err := json.Unmarshal(types, &destination.EventTypes); err != nil {
			return nil, err
		}
		destinations = append(destinations, destination)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate webhook destinations: %w", err)
	}
	return destinations, nil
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
	return s.createIdempotent(ctx, event, key, requestHash, false)
}

func (s *PostgresStore) CreateIdempotentWithOutbox(ctx context.Context, event Event, key, requestHash string) (Event, bool, error) {
	return s.createIdempotent(ctx, event, key, requestHash, true)
}

func (s *PostgresStore) createIdempotent(ctx context.Context, event Event, key, requestHash string, withOutbox bool) (Event, bool, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return Event{}, false, fmt.Errorf("begin idempotent event transaction: %w", err)
	}
	defer tx.Rollback()

	var existingHash, existingEventID string
	// Serialize first use of the same key, including when no row exists yet.
	if _, err := tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock(hashtext($1), hashtext($2))`, event.TenantID, key); err != nil {
		return Event{}, false, fmt.Errorf("lock idempotency key: %w", err)
	}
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

	if err := insertEvent(ctx, tx, event); err != nil {
		return Event{}, false, err
	}
	if withOutbox {
		if err := insertOutboxDeliveries(ctx, tx, event); err != nil {
			return Event{}, false, err
		}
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

type execer interface {
	ExecContext(context.Context, string, ...any) (sql.Result, error)
}

func insertEvent(ctx context.Context, exec execer, event Event) error {
	if _, err := exec.ExecContext(ctx, `
		INSERT INTO events (id, tenant_id, type, data, status, created_at)
		VALUES ($1, $2, $3, $4, $5, $6)
	`, event.ID, event.TenantID, event.Type, event.Data, event.Status, event.CreatedAt); err != nil {
		return fmt.Errorf("insert event: %w", err)
	}
	return nil
}

func insertOutboxDeliveries(ctx context.Context, exec execer, event Event) error {
	if _, err := exec.ExecContext(ctx, `
		INSERT INTO webhook_deliveries (id, tenant_id, event_id, destination_id, status, attempts, available_at, created_at)
		SELECT $1 || ':' || id, tenant_id, $1, id, 'pending', 0, $2, $2
		FROM webhook_destinations
		WHERE tenant_id = $3 AND enabled = TRUE AND (event_types='[]'::jsonb OR event_types ? $4)
	`, event.ID, event.CreatedAt, event.TenantID, event.Type); err != nil {
		return fmt.Errorf("insert outbox deliveries: %w", err)
	}
	return nil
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
