package api

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/Hugo510/hookforge/internal/events"
)

func TestCreateAndGetEvent(t *testing.T) {
	handler := NewHandler(events.NewMemoryStore())
	create := httptest.NewRequest(http.MethodPost, "/v1/events", strings.NewReader(`{"type":"invoice.created","data":{"amount":100}}`))
	created := httptest.NewRecorder()

	handler.ServeHTTP(created, create)
	if created.Code != http.StatusCreated {
		t.Fatalf("POST /v1/events status = %d, want %d", created.Code, http.StatusCreated)
	}
	var event events.Event
	if err := json.NewDecoder(created.Body).Decode(&event); err != nil {
		t.Fatal(err)
	}
	if event.ID == "" || event.Status != "accepted" {
		t.Fatalf("created event = %#v", event)
	}

	get := httptest.NewRequest(http.MethodGet, "/v1/events/"+event.ID, nil)
	fetched := httptest.NewRecorder()
	handler.ServeHTTP(fetched, get)
	if fetched.Code != http.StatusOK {
		t.Fatalf("GET /v1/events/{id} status = %d, want %d", fetched.Code, http.StatusOK)
	}
}

func TestCreateEventRejectsUnknownFields(t *testing.T) {
	handler := NewHandler(events.NewMemoryStore())
	request := httptest.NewRequest(http.MethodPost, "/v1/events", strings.NewReader(`{"type":"invoice.created","data":{},"extra":true}`))
	recorder := httptest.NewRecorder()

	handler.ServeHTTP(recorder, request)
	if recorder.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want %d", recorder.Code, http.StatusBadRequest)
	}
}

func TestHealthEndpoints(t *testing.T) {
	handler := NewHandler(events.NewMemoryStore())
	for _, path := range []string{"/healthz", "/readyz"} {
		recorder := httptest.NewRecorder()
		handler.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, path, nil))
		if recorder.Code != http.StatusOK {
			t.Errorf("GET %s status = %d, want %d", path, recorder.Code, http.StatusOK)
		}
	}
}

func TestAPIKeyAndTenantIsolation(t *testing.T) {
	store := events.NewMemoryStore()
	tenantA := NewHandlerWithAuth(store, AuthConfig{APIKey: "secret", TenantID: "tenant-a"})
	tenantB := NewHandlerWithAuth(store, AuthConfig{APIKey: "secret", TenantID: "tenant-b"})

	unauthorized := httptest.NewRecorder()
	tenantA.ServeHTTP(unauthorized, httptest.NewRequest(http.MethodPost, "/v1/events", strings.NewReader(`{"type":"invoice.created","data":{}}`)))
	if unauthorized.Code != http.StatusUnauthorized {
		t.Fatalf("unauthorized status = %d, want %d", unauthorized.Code, http.StatusUnauthorized)
	}

	request := httptest.NewRequest(http.MethodPost, "/v1/events", strings.NewReader(`{"type":"invoice.created","data":{}}`))
	request.Header.Set("X-API-Key", "secret")
	created := httptest.NewRecorder()
	tenantA.ServeHTTP(created, request)
	if created.Code != http.StatusCreated {
		t.Fatalf("authorized status = %d, want %d", created.Code, http.StatusCreated)
	}
	var event events.Event
	if err := json.NewDecoder(created.Body).Decode(&event); err != nil {
		t.Fatal(err)
	}
	if event.TenantID != "tenant-a" {
		t.Fatalf("event tenant_id = %q, want tenant-a", event.TenantID)
	}

	get := httptest.NewRequest(http.MethodGet, "/v1/events/"+event.ID, nil)
	get.Header.Set("X-API-Key", "secret")
	isolated := httptest.NewRecorder()
	tenantB.ServeHTTP(isolated, get)
	if isolated.Code != http.StatusNotFound {
		t.Fatalf("cross-tenant status = %d, want %d", isolated.Code, http.StatusNotFound)
	}
}

func TestIdempotencyKeyReplaysSameEvent(t *testing.T) {
	handler := NewHandler(events.NewMemoryStore())
	body := `{"type":"invoice.created","data":{"amount":100}}`

	first := httptest.NewRequest(http.MethodPost, "/v1/events", strings.NewReader(body))
	first.Header.Set("Idempotency-Key", "invoice-100")
	firstResponse := httptest.NewRecorder()
	handler.ServeHTTP(firstResponse, first)
	if firstResponse.Code != http.StatusCreated {
		t.Fatalf("first status = %d, want %d", firstResponse.Code, http.StatusCreated)
	}
	var original events.Event
	if err := json.NewDecoder(firstResponse.Body).Decode(&original); err != nil {
		t.Fatal(err)
	}

	replay := httptest.NewRequest(http.MethodPost, "/v1/events", strings.NewReader(body))
	replay.Header.Set("Idempotency-Key", "invoice-100")
	replayResponse := httptest.NewRecorder()
	handler.ServeHTTP(replayResponse, replay)
	if replayResponse.Code != http.StatusOK {
		t.Fatalf("replay status = %d, want %d", replayResponse.Code, http.StatusOK)
	}
	var repeated events.Event
	if err := json.NewDecoder(replayResponse.Body).Decode(&repeated); err != nil {
		t.Fatal(err)
	}
	if repeated.ID != original.ID {
		t.Fatalf("replay ID = %q, want %q", repeated.ID, original.ID)
	}

	conflict := httptest.NewRequest(http.MethodPost, "/v1/events", strings.NewReader(`{"type":"invoice.created","data":{"amount":200}}`))
	conflict.Header.Set("Idempotency-Key", "invoice-100")
	conflictResponse := httptest.NewRecorder()
	handler.ServeHTTP(conflictResponse, conflict)
	if conflictResponse.Code != http.StatusConflict {
		t.Fatalf("conflict status = %d, want %d", conflictResponse.Code, http.StatusConflict)
	}
}
