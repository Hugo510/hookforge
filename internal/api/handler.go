package api

import (
	"encoding/json"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/Hugo510/hookforge/internal/events"
)

type Handler struct {
	store events.Store
}

func NewHandler(store events.Store) http.Handler {
	return NewHandlerWithAuth(store, AuthConfig{})
}

func NewHandlerWithAuth(store events.Store, auth AuthConfig) http.Handler {
	if store == nil {
		panic("api.NewHandler: nil event store")
	}
	handler := &Handler{store: store}
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", handler.health)
	mux.HandleFunc("/readyz", handler.ready)
	mux.Handle("/v1/events", auth.Require(http.HandlerFunc(handler.events)))
	mux.Handle("/v1/events/", auth.Require(http.HandlerFunc(handler.eventByID)))
	return requestLogging(mux)
}

type createEventRequest struct {
	Type string          `json:"type"`
	Data json.RawMessage `json:"data"`
}

func (h *Handler) events(writer http.ResponseWriter, request *http.Request) {
	if request.Method != http.MethodPost {
		writeError(writer, http.StatusMethodNotAllowed, "method not allowed")
		return
	}

	var input createEventRequest
	decoder := json.NewDecoder(request.Body)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&input); err != nil {
		writeError(writer, http.StatusBadRequest, "request body must be valid JSON")
		return
	}

	id, err := events.NewID()
	if err != nil {
		writeError(writer, http.StatusInternalServerError, "could not create event")
		return
	}
	event := events.Event{
		ID:        id,
		TenantID:  tenantIDFromContext(request.Context()),
		Type:      strings.TrimSpace(input.Type),
		Data:      input.Data,
		Status:    "accepted",
		CreatedAt: time.Now().UTC(),
	}
	if err := events.Validate(event); err != nil {
		writeError(writer, http.StatusBadRequest, err.Error())
		return
	}
	if err := h.store.Create(request.Context(), event); err != nil {
		writeError(writer, http.StatusInternalServerError, "could not store event")
		return
	}

	writeJSON(writer, http.StatusCreated, event)
}

func (h *Handler) eventByID(writer http.ResponseWriter, request *http.Request) {
	if request.Method != http.MethodGet {
		writeError(writer, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	id := strings.TrimPrefix(request.URL.Path, "/v1/events/")
	if id == "" || strings.Contains(id, "/") {
		writeError(writer, http.StatusNotFound, "event not found")
		return
	}
	event, found, err := h.store.Get(request.Context(), tenantIDFromContext(request.Context()), id)
	if err != nil {
		writeError(writer, http.StatusInternalServerError, "could not retrieve event")
		return
	}
	if !found {
		writeError(writer, http.StatusNotFound, "event not found")
		return
	}
	writeJSON(writer, http.StatusOK, event)
}

func (h *Handler) health(writer http.ResponseWriter, _ *http.Request) {
	writeJSON(writer, http.StatusOK, map[string]string{"status": "ok"})
}

func (h *Handler) ready(writer http.ResponseWriter, _ *http.Request) {
	writeJSON(writer, http.StatusOK, map[string]string{"status": "ready"})
}

func requestLogging(next http.Handler) http.Handler {
	return http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		started := time.Now()
		wrapped := &statusWriter{ResponseWriter: writer, status: http.StatusOK}
		next.ServeHTTP(wrapped, request)
		slog.InfoContext(request.Context(), "http request",
			"method", request.Method,
			"path", request.URL.Path,
			"status", wrapped.status,
			"duration", time.Since(started).Round(time.Microsecond),
		)
	})
}

type statusWriter struct {
	http.ResponseWriter
	status int
}

func (w *statusWriter) WriteHeader(status int) {
	w.status = status
	w.ResponseWriter.WriteHeader(status)
}

func writeJSON(writer http.ResponseWriter, status int, value any) {
	writer.Header().Set("Content-Type", "application/json")
	writer.WriteHeader(status)
	_ = json.NewEncoder(writer).Encode(value)
}

func writeError(writer http.ResponseWriter, status int, message string) {
	writeJSON(writer, status, map[string]string{"error": message})
}
