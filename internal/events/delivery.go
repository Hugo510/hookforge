package events

import (
	"context"
	"database/sql"
	"errors"
	"time"
)

const MaxAttempts = 5

type Job struct {
	Delivery
	Event Event
	URL   string
}

type DeliveryStore interface {
	Claim(context.Context, time.Time) (Job, bool, error)
	Finish(context.Context, Job, string, time.Time, string) error
	ListDeliveries(context.Context, string) ([]Delivery, error)
}

var ErrLeaseLost = errors.New("delivery lease lost")

func (s *MemoryStore) Claim(_ context.Context, now time.Time) (Job, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for id, d := range s.deliveries {
		if d.Status == "processing" && !d.LeaseUntil.After(now) && d.Attempts >= MaxAttempts {
			d.Status, d.LastError = "dead", "lease expired"
			s.deliveries[id] = d
		}
	}
	for id, d := range s.deliveries {
		if (d.Status == "pending" && !d.AvailableAt.After(now)) || (d.Status == "processing" && !d.LeaseUntil.After(now)) {
			d.Status = "processing"
			d.Attempts++
			d.LeaseUntil = now.Add(time.Minute)
			s.deliveries[id] = d
			return Job{Delivery: d, Event: s.events[d.EventID], URL: s.destinations[d.DestinationID].URL}, true, nil
		}
	}
	return Job{}, false, nil
}

func (s *MemoryStore) Finish(_ context.Context, job Job, status string, next time.Time, reason string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	d := s.deliveries[job.ID]
	if d.Status != "processing" || d.Attempts != job.Attempts {
		return ErrLeaseLost
	}
	d.Status, d.AvailableAt, d.LastError = status, next, reason
	d.LeaseUntil = time.Time{}
	s.deliveries[d.ID] = d
	return nil
}

func (s *MemoryStore) ListDeliveries(_ context.Context, tenant string) ([]Delivery, error) {
	result := make([]Delivery, 0)
	for _, d := range s.PendingDeliveries() {
		if d.TenantID == tenant {
			result = append(result, d)
		}
	}
	return result, nil
}

func (s *PostgresStore) Claim(ctx context.Context, now time.Time) (Job, bool, error) {
	_, err := s.db.ExecContext(ctx, `UPDATE webhook_deliveries SET status='dead', last_error='lease expired', lease_until=NULL WHERE status='processing' AND lease_until <= $1 AND attempts >= $2`, now, MaxAttempts)
	if err != nil {
		return Job{}, false, err
	}
	var j Job
	var data []byte
	err = s.db.QueryRowContext(ctx, `
		WITH candidate AS (
			SELECT id FROM webhook_deliveries
			WHERE (status='pending' AND available_at <= $1)
			   OR (status='processing' AND lease_until <= $1 AND attempts < $3)
			ORDER BY available_at, id LIMIT 1 FOR UPDATE SKIP LOCKED
		), claimed AS (
			UPDATE webhook_deliveries d SET status='processing', attempts=d.attempts+1, lease_until=$2
			FROM candidate WHERE d.id=candidate.id RETURNING d.*
		)
		SELECT c.id,c.tenant_id,c.event_id,c.destination_id,c.status,c.attempts,c.available_at,c.created_at,c.lease_until,c.last_error,
		       e.id,e.tenant_id,e.type,e.data,e.status,e.created_at,w.url
		FROM claimed c JOIN events e ON e.id=c.event_id AND e.tenant_id=c.tenant_id
		JOIN webhook_destinations w ON w.id=c.destination_id AND w.tenant_id=c.tenant_id
	`, now, now.Add(time.Minute), MaxAttempts).Scan(&j.ID, &j.TenantID, &j.EventID, &j.DestinationID, &j.Status, &j.Attempts, &j.AvailableAt, &j.CreatedAt, &j.LeaseUntil, &j.LastError,
		&j.Event.ID, &j.Event.TenantID, &j.Event.Type, &data, &j.Event.Status, &j.Event.CreatedAt, &j.URL)
	if errors.Is(err, sql.ErrNoRows) {
		return Job{}, false, nil
	}
	j.Event.Data = data
	return j, err == nil, err
}

func (s *PostgresStore) Finish(ctx context.Context, job Job, status string, next time.Time, reason string) error {
	r, err := s.db.ExecContext(ctx, `UPDATE webhook_deliveries SET status=$1,available_at=$2,last_error=$3,lease_until=NULL WHERE id=$4 AND status='processing' AND attempts=$5`, status, next, reason, job.ID, job.Attempts)
	if err != nil {
		return err
	}
	n, err := r.RowsAffected()
	if err == nil && n == 0 {
		return ErrLeaseLost
	}
	return err
}

func (s *PostgresStore) ListDeliveries(ctx context.Context, tenant string) ([]Delivery, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT id,tenant_id,event_id,destination_id,status,attempts,available_at,created_at,last_error FROM webhook_deliveries WHERE tenant_id=$1 ORDER BY created_at,id`, tenant)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	result := make([]Delivery, 0)
	for rows.Next() {
		var d Delivery
		if err := rows.Scan(&d.ID, &d.TenantID, &d.EventID, &d.DestinationID, &d.Status, &d.Attempts, &d.AvailableAt, &d.CreatedAt, &d.LastError); err != nil {
			return nil, err
		}
		result = append(result, d)
	}
	return result, rows.Err()
}
