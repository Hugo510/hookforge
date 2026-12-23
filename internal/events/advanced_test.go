package events

import (
	"context"
	"sync"
	"testing"
	"time"
)

func TestConcurrentClaims(t *testing.T) {
	ctx := context.Background()
	s := NewMemoryStore()
	now := time.Now()
	if err := s.CreateDestination(ctx, Destination{ID: "d", TenantID: "t", Name: "test", URL: "https://example.test", Enabled: true}); err != nil {
		t.Fatal(err)
	}
	if err := s.CreateWithOutbox(ctx, Event{ID: "e", TenantID: "t", Type: "test", Data: []byte("{}"), CreatedAt: now}); err != nil {
		t.Fatal(err)
	}
	claims := make(chan bool, 16)
	var group sync.WaitGroup
	for i := 0; i < 16; i++ {
		group.Go(func() {
			_, ok, err := s.Claim(ctx, now)
			if err != nil {
				t.Error(err)
			}
			claims <- ok
		})
	}
	group.Wait()
	close(claims)
	count := 0
	for ok := range claims {
		if ok {
			count++
		}
	}
	if count != 1 {
		t.Fatalf("successful claims=%d", count)
	}
}

func TestSubscriptionsReplayAndFiltering(t *testing.T) {
	ctx := context.Background()
	s := NewMemoryStore()
	now := time.Now().UTC()
	for _, d := range []Destination{
		{ID: "a", TenantID: "tenant", Name: "match", URL: "https://example.test", Enabled: true, EventTypes: []string{"invoice.created"}},
		{ID: "b", TenantID: "tenant", Name: "other", URL: "https://example.test", Enabled: true, EventTypes: []string{"invoice.paid"}},
	} {
		if err := s.CreateDestination(ctx, d); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.CreateWithOutbox(ctx, Event{ID: "e", TenantID: "tenant", Type: "invoice.created", Data: []byte("{}"), CreatedAt: now}); err != nil {
		t.Fatal(err)
	}
	job, ok, err := s.Claim(ctx, now)
	if err != nil || !ok || job.DestinationID != "a" {
		t.Fatalf("claim: %+v %v %v", job, ok, err)
	}
	if err = s.Finish(ctx, job, "dead", now, "failed"); err != nil {
		t.Fatal(err)
	}
	list, err := s.QueryDeliveries(ctx, "tenant", DeliveryQuery{Status: "dead", EventID: "e", Limit: 1})
	if err != nil || len(list) != 1 {
		t.Fatalf("filter: %+v %v", list, err)
	}
	if ok, err = s.Replay(ctx, "other", job.ID, now); ok || err != nil {
		t.Fatal("cross tenant replay")
	}
	if ok, err = s.Replay(ctx, "tenant", job.ID, now); !ok || err != nil {
		t.Fatalf("replay: %v %v", ok, err)
	}
	if ok, err = s.Replay(ctx, "tenant", job.ID, now); ok || err != nil {
		t.Fatal("duplicate replay")
	}
	second, ok, err := s.Claim(ctx, now.Add(time.Second))
	if err != nil || !ok || second.ID != job.ID || second.Attempts != 1 {
		t.Fatalf("reclaim: %+v", second)
	}
	if err = s.Finish(ctx, job, "delivered", now, ""); err != ErrLeaseLost {
		t.Fatalf("stale finish: %v", err)
	}
}

func TestCircuitBreaker(t *testing.T) {
	b := NewCircuitBreaker()
	now := time.Now()
	for i := 0; i < 3; i++ {
		b.record("d", false, false, now)
	}
	if ok, _, _ := b.allow("d", now); ok {
		t.Fatal("open circuit allowed a request")
	}
	if ok, _, _ := b.allow("other", now); !ok {
		t.Fatal("different destination blocked")
	}
	later := now.Add(31 * time.Second)
	if ok, probe, _ := b.allow("d", later); !ok || !probe {
		t.Fatal("probe missing")
	}
	if ok, _, _ := b.allow("d", later); ok {
		t.Fatal("duplicate probe")
	}
	b.record("d", true, true, later)
	if ok, probe, _ := b.allow("d", later); !ok || probe {
		t.Fatal("circuit did not close")
	}
}

func BenchmarkMemoryOutbox(b *testing.B) {
	ctx := context.Background()
	s := NewMemoryStore()
	if err := s.CreateDestination(ctx, Destination{ID: "d", TenantID: "t", Name: "test", URL: "https://example.test", Enabled: true}); err != nil {
		b.Fatal(err)
	}
	event := Event{TenantID: "t", Type: "test", Data: []byte("{}"), CreatedAt: time.Now()}
	b.ReportAllocs()
	for b.Loop() {
		id, err := NewID()
		if err != nil {
			b.Fatal(err)
		}
		event.ID = id
		if err = s.CreateWithOutbox(ctx, event); err != nil {
			b.Fatal(err)
		}
		// Bound benchmark memory independently of iteration count.
		s.mu.Lock()
		clear(s.events)
		clear(s.deliveries)
		s.mu.Unlock()
	}
}
