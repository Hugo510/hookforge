package events

import (
	"context"
	"encoding/json"
	"testing"
	"time"
)

func TestCreateWithOutboxCreatesDeliveryForEachEnabledTenantDestination(t *testing.T) {
	store := NewMemoryStore()
	createdAt := time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)

	if err := store.CreateDestination(context.Background(), Destination{
		ID: "destination-1", TenantID: "tenant-a", Name: "Billing", URL: "https://billing.example.test/hooks", Enabled: true, CreatedAt: createdAt,
	}); err != nil {
		t.Fatal(err)
	}
	if err := store.CreateDestination(context.Background(), Destination{
		ID: "destination-2", TenantID: "tenant-a", Name: "Disabled", URL: "https://disabled.example.test/hooks", Enabled: false, CreatedAt: createdAt,
	}); err != nil {
		t.Fatal(err)
	}
	if err := store.CreateDestination(context.Background(), Destination{
		ID: "destination-3", TenantID: "tenant-b", Name: "Other tenant", URL: "https://other.example.test/hooks", Enabled: true, CreatedAt: createdAt,
	}); err != nil {
		t.Fatal(err)
	}

	event := Event{ID: "event-1", TenantID: "tenant-a", Type: "invoice.created", Data: json.RawMessage(`{"amount":100}`), Status: "accepted", CreatedAt: createdAt}
	if err := store.CreateWithOutbox(context.Background(), event); err != nil {
		t.Fatal(err)
	}

	deliveries := store.PendingDeliveries()
	if len(deliveries) != 1 {
		t.Fatalf("pending deliveries = %d, want 1", len(deliveries))
	}
	if deliveries[0].EventID != event.ID || deliveries[0].DestinationID != "destination-1" || deliveries[0].Status != "pending" {
		t.Fatalf("delivery = %#v", deliveries[0])
	}
}
