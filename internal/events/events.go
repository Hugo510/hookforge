package events

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/url"
	"slices"
	"sort"
	"strings"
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

// Destination is a tenant-owned webhook endpoint.
type Destination struct {
	EventTypes []string  `json:"event_types,omitempty"`
	ID         string    `json:"id"`
	TenantID   string    `json:"tenant_id"`
	Name       string    `json:"name"`
	URL        string    `json:"url"`
	Enabled    bool      `json:"enabled"`
	CreatedAt  time.Time `json:"created_at"`
}

// Delivery is a durable pending delivery created by the outbox transaction.
type Delivery struct {
	ID            string    `json:"id"`
	TenantID      string    `json:"tenant_id"`
	EventID       string    `json:"event_id"`
	DestinationID string    `json:"destination_id"`
	Status        string    `json:"status"`
	Attempts      int       `json:"attempts"`
	AvailableAt   time.Time `json:"available_at"`
	CreatedAt     time.Time `json:"created_at"`
	LeaseUntil    time.Time `json:"-"`
	LastError     string    `json:"last_error,omitempty"`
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

type DestinationStore interface {
	CreateDestination(context.Context, Destination) error
	ListDestinations(context.Context, string) ([]Destination, error)
}

type OutboxStore interface {
	CreateWithOutbox(context.Context, Event) error
}

type IdempotencyOutboxStore interface {
	CreateIdempotentWithOutbox(context.Context, Event, string, string) (Event, bool, error)
}

// MemoryStore is a concurrency-safe development store.
type MemoryStore struct {
	mu           sync.RWMutex
	events       map[string]Event
	idempotency  map[string]idempotencyRecord
	destinations map[string]Destination
	deliveries   map[string]Delivery
}

type idempotencyRecord struct {
	requestHash string
	eventID     string
}

func NewMemoryStore() *MemoryStore {
	return &MemoryStore{
		events:       make(map[string]Event),
		idempotency:  make(map[string]idempotencyRecord),
		destinations: make(map[string]Destination),
		deliveries:   make(map[string]Delivery),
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

func (s *MemoryStore) CreateWithOutbox(_ context.Context, event Event) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.createWithOutboxLocked(event)
}

func (s *MemoryStore) createWithOutboxLocked(event Event) error {
	if _, exists := s.events[event.ID]; exists {
		return fmt.Errorf("event %q already exists", event.ID)
	}
	s.events[event.ID] = event
	for _, destination := range s.destinations {
		if destination.TenantID != event.TenantID || !destination.Enabled || (len(destination.EventTypes) > 0 && !slices.Contains(destination.EventTypes, event.Type)) {
			continue
		}
		deliveryID, err := NewID()
		if err != nil {
			delete(s.events, event.ID)
			return fmt.Errorf("generate delivery ID: %w", err)
		}
		s.deliveries[deliveryID] = Delivery{
			ID: deliveryID, TenantID: event.TenantID, EventID: event.ID,
			DestinationID: destination.ID, Status: "pending", AvailableAt: event.CreatedAt, CreatedAt: event.CreatedAt,
		}
	}
	return nil
}

func (s *MemoryStore) CreateDestination(_ context.Context, destination Destination) error {
	if err := ValidateDestination(destination); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, exists := s.destinations[destination.ID]; exists {
		return fmt.Errorf("destination %q already exists", destination.ID)
	}
	s.destinations[destination.ID] = destination
	return nil
}

func (s *MemoryStore) ListDestinations(_ context.Context, tenantID string) ([]Destination, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	destinations := make([]Destination, 0)
	for _, destination := range s.destinations {
		if destination.TenantID == tenantID {
			destinations = append(destinations, destination)
		}
	}
	sort.Slice(destinations, func(i, j int) bool { return destinations[i].CreatedAt.Before(destinations[j].CreatedAt) })
	return destinations, nil
}

func (s *MemoryStore) PendingDeliveries() []Delivery {
	s.mu.RLock()
	defer s.mu.RUnlock()
	deliveries := make([]Delivery, 0, len(s.deliveries))
	for _, delivery := range s.deliveries {
		deliveries = append(deliveries, delivery)
	}
	sort.Slice(deliveries, func(i, j int) bool { return deliveries[i].CreatedAt.Before(deliveries[j].CreatedAt) })
	return deliveries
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

func (s *MemoryStore) CreateIdempotentWithOutbox(_ context.Context, event Event, key, requestHash string) (Event, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	compositeKey := event.TenantID + "\x00" + key
	if record, exists := s.idempotency[compositeKey]; exists {
		if record.requestHash != requestHash {
			return Event{}, false, ErrIdempotencyConflict
		}
		return s.events[record.eventID], false, nil
	}
	if err := s.createWithOutboxLocked(event); err != nil {
		return Event{}, false, err
	}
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

func ValidateDestination(destination Destination) error {
	if len(destination.EventTypes) > 100 {
		return fmt.Errorf("at most 100 subscribed event types")
	}
	for _, kind := range destination.EventTypes {
		if kind == "" || len(kind) > maxEventTypeLength || strings.TrimSpace(kind) != kind {
			return fmt.Errorf("invalid subscribed event type")
		}
	}
	if destination.TenantID == "" {
		return fmt.Errorf("tenant ID is required")
	}
	if strings.TrimSpace(destination.Name) == "" || len(destination.Name) > 100 {
		return fmt.Errorf("destination name must be between 1 and 100 characters")
	}
	parsed, err := url.ParseRequestURI(destination.URL)
	if err != nil || parsed.Scheme != "https" || parsed.Hostname() == "" || parsed.User != nil || (parsed.Port() != "" && parsed.Port() != "443") {
		return fmt.Errorf("destination URL must use HTTPS on port 443 without credentials")
	}
	return nil
}
