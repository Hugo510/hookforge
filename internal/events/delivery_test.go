package events

import (
	"context"
	"testing"
	"time"
)

func TestDeliveryLeaseRecoveryAndDeadLetter(t *testing.T) {
	ctx := context.Background()
	s := NewMemoryStore()
	now := time.Now()
	if err := s.CreateDestination(ctx, Destination{ID: "d", TenantID: "t", Name: "test", URL: "https://example.test", Enabled: true}); err != nil {
		t.Fatal(err)
	}
	if err := s.CreateWithOutbox(ctx, Event{ID: "e", TenantID: "t", CreatedAt: now}); err != nil {
		t.Fatal(err)
	}
	first, ok, err := s.Claim(ctx, now)
	if err != nil || !ok {
		t.Fatalf("claim: %v %v", ok, err)
	}
	if _, ok, err := s.Claim(ctx, now); ok || err != nil {
		t.Fatalf("duplicate claim: %v %v", ok, err)
	}
	for i := 2; i <= MaxAttempts; i++ {
		now = now.Add(time.Minute)
		job, ok, err := s.Claim(ctx, now)
		if err != nil || !ok || job.Attempts != i {
			t.Fatalf("claim attempt %d: %+v %v %v", i, job, ok, err)
		}
	}
	if err := s.Finish(ctx, first, "delivered", now, ""); err != ErrLeaseLost {
		t.Fatalf("stale completion: %v", err)
	}
	if _, ok, err := s.Claim(ctx, now.Add(time.Minute)); ok || err != nil {
		t.Fatalf("exhausted claim: %v %v", ok, err)
	}
	list, err := s.ListDeliveries(ctx, "t")
	if err != nil || len(list) != 1 || list[0].Status != "dead" {
		t.Fatalf("dead letter: %+v %v", list, err)
	}
}
