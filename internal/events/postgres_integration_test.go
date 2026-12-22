//go:build integration

package events

import (
	"context"
	"database/sql"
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
	if got.ID != want.ID || got.TenantID != want.TenantID || got.Type != want.Type || got.Status != want.Status || string(got.Data) != string(want.Data) {
		t.Fatalf("got event %#v, want %#v", got, want)
	}
}
