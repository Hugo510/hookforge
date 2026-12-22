package events

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"sync"
	"time"
)

const maxEventTypeLength = 100

var ErrIdempotencyConflict = fmt.Errorf("idempotency key was used with a different request")

// Event is an event accepted by hookforge.
type Event struct {
	ID        string          `json:"id"`
	TenantID  string          `json:"tenant_id"`
	Type      string          `json:"type"`
	Data      json.RawMessage `json:"data"`
	Status    string          `json:"status"`
	CreatedAt time.Time       `json:"created_at"`
}

// Store persists events. The first implementation is in memory; PostgreSQL
// will implement this interface in a later milestone.
type Store interface {
	Create(context.Context, Event) error
	Get(context.Context, string, string) (Event, bool, error)
}

type IdempotencyStore interface {
	CreateIdempotent(context.Context, Event, string, string) (Event, bool, error)
}

// MemoryStore is a concurrency-safe development store.
type MemoryStore struct {
	mu          sync.RWMutex
	events      map[string]Event
	idempotency map[string]idempotencyRecord
}

type idempotencyRecord struct {
	requestHash string
	eventID     string
}

func NewMemoryStore() *MemoryStore {
	return &MemoryStore{
		events:      make(map[string]Event),
		idempotency: make(map[string]idempotencyRecord),
	}
}

func (s *MemoryStore) Create(_ context.Context, event Event) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, exists := s.events[event.ID]; exists {
		return fmt.Errorf("event %q already exists", event.ID)
	}
	s.events[event.ID] = event
	return nil
}

func (s *MemoryStore) Get(_ context.Context, tenantID, id string) (Event, bool, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	event, ok := s.events[id]
	if ok && event.TenantID != tenantID {
		return Event{}, false, nil
	}
	return event, ok, nil
}

func (s *MemoryStore) CreateIdempotent(_ context.Context, event Event, key, requestHash string) (Event, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	compositeKey := event.TenantID + "\x00" + key
	if record, exists := s.idempotency[compositeKey]; exists {
		if record.requestHash != requestHash {
			return Event{}, false, ErrIdempotencyConflict
		}
		return s.events[record.eventID], false, nil
	}
	s.events[event.ID] = event
	s.idempotency[compositeKey] = idempotencyRecord{requestHash: requestHash, eventID: event.ID}
	return event, true, nil
}

func NewID() (string, error) {
	bytes := make([]byte, 16)
	if _, err := rand.Read(bytes); err != nil {
		return "", fmt.Errorf("generate event ID: %w", err)
	}
	return hex.EncodeToString(bytes), nil
}

func Validate(event Event) error {
	if event.TenantID == "" {
		return fmt.Errorf("tenant ID is required")
	}
	if event.Type == "" {
		return fmt.Errorf("event type is required")
	}
	if len(event.Type) > maxEventTypeLength {
		return fmt.Errorf("event type must be at most %d characters", maxEventTypeLength)
	}
	if len(event.Data) == 0 || !json.Valid(event.Data) {
		return fmt.Errorf("event data must be valid JSON")
	}
	return nil
}
