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
