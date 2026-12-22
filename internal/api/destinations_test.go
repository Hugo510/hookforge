package api

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/Hugo510/hookforge/internal/events"
)

func TestCreateAndListDestinations(t *testing.T) {
	store := events.NewMemoryStore()
	handler := NewHandlerWithAuth(store, AuthConfig{APIKey: "secret", TenantID: "tenant-a"})

	create := httptest.NewRequest(http.MethodPost, "/v1/destinations", strings.NewReader(`{"name":"Billing","url":"https://billing.example.test/hooks"}`))
	create.Header.Set("X-API-Key", "secret")
	created := httptest.NewRecorder()
	handler.ServeHTTP(created, create)
	if created.Code != http.StatusCreated {
		t.Fatalf("POST /v1/destinations status = %d, want %d", created.Code, http.StatusCreated)
	}

	var destination events.Destination
	if err := json.NewDecoder(created.Body).Decode(&destination); err != nil {
		t.Fatal(err)
	}
	if destination.TenantID != "tenant-a" || destination.Name != "Billing" || !destination.Enabled {
		t.Fatalf("created destination = %#v", destination)
	}

	list := httptest.NewRequest(http.MethodGet, "/v1/destinations", nil)
	list.Header.Set("X-API-Key", "secret")
	listed := httptest.NewRecorder()
	handler.ServeHTTP(listed, list)
	if listed.Code != http.StatusOK {
		t.Fatalf("GET /v1/destinations status = %d, want %d", listed.Code, http.StatusOK)
	}
	var destinations []events.Destination
	if err := json.NewDecoder(listed.Body).Decode(&destinations); err != nil {
		t.Fatal(err)
	}
	if len(destinations) != 1 || destinations[0].ID != destination.ID {
		t.Fatalf("destinations = %#v", destinations)
	}

	eventRequest := httptest.NewRequest(http.MethodPost, "/v1/events", strings.NewReader(`{"type":"invoice.created","data":{}}`))
	eventRequest.Header.Set("X-API-Key", "secret")
	eventResponse := httptest.NewRecorder()
	handler.ServeHTTP(eventResponse, eventRequest)
	if eventResponse.Code != http.StatusCreated {
		t.Fatalf("POST /v1/events status = %d, want %d", eventResponse.Code, http.StatusCreated)
	}
	if deliveries := store.PendingDeliveries(); len(deliveries) != 1 || deliveries[0].DestinationID != destination.ID {
		t.Fatalf("pending deliveries = %#v", deliveries)
	}
}

func TestCreateDestinationRejectsInvalidURL(t *testing.T) {
	handler := NewHandler(events.NewMemoryStore())
	request := httptest.NewRequest(http.MethodPost, "/v1/destinations", strings.NewReader(`{"name":"Billing","url":"localhost/hooks"}`))
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, request)
	if recorder.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want %d", recorder.Code, http.StatusBadRequest)
	}
}
