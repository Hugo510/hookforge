//go:build integration

package events

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"os"
	"testing"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"
)

func TestPostgresStore(t *testing.T) {
	databaseURL := os.Getenv("DATABASE_URL")
	if databaseURL == "" {
		t.Skip("DATABASE_URL is required for the PostgreSQL integration test")
	}

	db, err := sql.Open("pgx", databaseURL)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := db.PingContext(ctx); err != nil {
		t.Fatal(err)
	}
	if err := Migrate(ctx, db); err != nil {
		t.Fatal(err)
	}
	if err := Migrate(ctx, db); err != nil {
		t.Fatalf("Migrate() should be idempotent: %v", err)
	}

	id, err := NewID()
	if err != nil {
		t.Fatal(err)
	}
	want := Event{
		ID:        id,
		TenantID:  "tenant-integration",
		Type:      "integration.test",
		Data:      []byte(`{"source":"postgres"}`),
		Status:    "accepted",
		CreatedAt: time.Now().UTC().Truncate(time.Microsecond),
	}
	store := NewPostgresStore(db)
	if err := store.Create(ctx, want); err != nil {
		t.Fatal(err)
	}

	got, found, err := store.Get(ctx, want.TenantID, want.ID)
	if err != nil {
		t.Fatal(err)
	}
	if !found {
		t.Fatalf("event %q was not found", want.ID)
	}
	var gotCompact, wantCompact bytes.Buffer
	if err := json.Compact(&gotCompact, got.Data); err != nil {
		t.Fatal(err)
	}
	if err := json.Compact(&wantCompact, want.Data); err != nil {
		t.Fatal(err)
	}
	if got.ID != want.ID || got.TenantID != want.TenantID || got.Type != want.Type || got.Status != want.Status || !bytes.Equal(gotCompact.Bytes(), wantCompact.Bytes()) {
		t.Fatalf("got event %#v, want %#v", got, want)
	}
}

func TestPostgresDeliveryLifecycle(t *testing.T) {
	databaseURL := os.Getenv("DATABASE_URL")
	if databaseURL == "" {
		t.Skip("DATABASE_URL is required")
	}
	db, err := sql.Open("pgx", databaseURL)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	id, err := NewID()
	if err != nil {
		t.Fatal(err)
	}
	schema := "hookforge_test_" + id
	if _, err = db.ExecContext(ctx, "CREATE SCHEMA "+schema); err != nil {
		t.Fatal(err)
	}
	defer db.ExecContext(context.Background(), "DROP SCHEMA "+schema+" CASCADE")
	if _, err = db.ExecContext(ctx, "SET search_path TO "+schema); err != nil {
		t.Fatal(err)
	}
	if err = Migrate(ctx, db); err != nil {
		t.Fatal(err)
	}
	s := NewPostgresStore(db)
	now := time.Now().UTC()
	if err = s.CreateDestination(ctx, Destination{ID: "d", TenantID: "t", Name: "test", URL: "https://example.test", Enabled: true, CreatedAt: now, EventTypes: []string{"test"}}); err != nil {
		t.Fatal(err)
	}
	if err = s.CreateDestination(ctx, Destination{ID: "other", TenantID: "t", Name: "other", URL: "https://example.test", Enabled: true, CreatedAt: now, EventTypes: []string{"other"}}); err != nil {
		t.Fatal(err)
	}
	event := Event{ID: "e", TenantID: "t", Type: "test", Data: []byte("{}"), Status: "accepted", CreatedAt: now}
	if _, created, err := s.CreateIdempotentWithOutbox(ctx, event, "key", "hash"); err != nil || !created {
		t.Fatalf("create: %v %v", created, err)
	}
	if _, created, err := s.CreateIdempotentWithOutbox(ctx, event, "key", "hash"); err != nil || created {
		t.Fatalf("replay: %v %v", created, err)
	}
	job, ok, err := s.Claim(ctx, now.Add(time.Second))
	if err != nil || !ok || job.Event.ID != "e" || job.URL != "https://example.test" {
		t.Fatalf("claim: %+v %v %v", job, ok, err)
	}
	if _, ok, err = s.Claim(ctx, now.Add(time.Second)); err != nil || ok {
		t.Fatalf("duplicate claim: %v %v", ok, err)
	}
	if err = s.Finish(ctx, job, "dead", now, "failed"); err != nil {
		t.Fatal(err)
	}
	filtered, err := s.QueryDeliveries(ctx, "t", DeliveryQuery{Status: "dead", EventID: "e", Limit: 1})
	if err != nil || len(filtered) != 1 {
		t.Fatalf("filtered: %+v %v", filtered, err)
	}
	if ok, err := s.Replay(ctx, "other", job.ID, now); ok || err != nil {
		t.Fatal("cross-tenant replay")
	}
	if ok, err := s.Replay(ctx, "t", job.ID, now); !ok || err != nil {
		t.Fatalf("replay: %v %v", ok, err)
	}
	second, ok, err := s.Claim(ctx, now.Add(2*time.Second))
	if err != nil || !ok || second.ID != job.ID {
		t.Fatalf("claim replay: %+v %v %v", second, ok, err)
	}
	if err = s.Finish(ctx, job, "delivered", now, ""); err != ErrLeaseLost {
		t.Fatalf("stale finish: %v", err)
	}
	if err = s.Finish(ctx, second, "delivered", now, ""); err != nil {
		t.Fatal(err)
	}
	list, err := s.ListDeliveries(ctx, "t")
	if err != nil || len(list) != 1 || list[0].Status != "delivered" {
		t.Fatalf("deliveries: %+v %v", list, err)
	}
}
