package api

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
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
	mux.Handle("/v1/destinations", auth.Require(http.HandlerFunc(handler.destinations)))
	mux.Handle("/v1/deliveries", auth.Require(http.HandlerFunc(handler.deliveries)))
	mux.Handle("/metrics", auth.Require(http.HandlerFunc(handler.metrics)))
	return requestLogging(mux)
}

func (h *Handler) deliveries(writer http.ResponseWriter, request *http.Request) {
	if request.Method != http.MethodGet {
		writeError(writer, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	store, ok := h.store.(events.DeliveryStore)
	if !ok {
		writeError(writer, http.StatusNotImplemented, "deliveries unavailable")
		return
	}
	deliveries, err := store.ListDeliveries(request.Context(), tenantIDFromContext(request.Context()))
	if err != nil {
		writeError(writer, http.StatusInternalServerError, "could not list deliveries")
		return
	}
	writeJSON(writer, http.StatusOK, deliveries)
}

func (h *Handler) metrics(writer http.ResponseWriter, request *http.Request) {
	if request.Method != http.MethodGet {
		writeError(writer, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	store, ok := h.store.(events.DeliveryStore)
	if !ok {
		writeError(writer, http.StatusNotImplemented, "metrics unavailable")
		return
	}
	deliveries, err := store.ListDeliveries(request.Context(), tenantIDFromContext(request.Context()))
	if err != nil {
		writeError(writer, http.StatusInternalServerError, "could not list deliveries")
		return
	}
	counts := make(map[string]int)
	for _, d := range deliveries {
		counts[d.Status]++
	}
	writer.Header().Set("Content-Type", "text/plain; version=0.0.4")
	fmt.Fprintln(writer, "# TYPE hookforge_deliveries gauge")
	for _, status := range []string{"pending", "processing", "delivered", "dead"} {
		fmt.Fprintf(writer, "hookforge_deliveries{status=%q} %d\n", status, counts[status])
	}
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

	body, err := io.ReadAll(io.LimitReader(request.Body, 1<<20+1))
	if err != nil {
		writeError(writer, http.StatusBadRequest, "could not read request body")
		return
	}
	if len(body) > 1<<20 {
		writeError(writer, http.StatusRequestEntityTooLarge, "request body is too large")
		return
	}
	var input createEventRequest
	decoder := json.NewDecoder(bytes.NewReader(body))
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
	idempotencyKey := strings.TrimSpace(request.Header.Get("Idempotency-Key"))
	created := true
	if idempotencyKey != "" {
		if len(idempotencyKey) > 255 {
			writeError(writer, http.StatusBadRequest, "Idempotency-Key must be at most 255 characters")
			return
		}
		idempotentStore, ok := h.store.(events.IdempotencyStore)
		if !ok {
			writeError(writer, http.StatusInternalServerError, "idempotency is not supported by this store")
			return
		}
		hash := sha256.Sum256(body)
		if outboxStore, ok := h.store.(events.IdempotencyOutboxStore); ok {
			event, created, err = outboxStore.CreateIdempotentWithOutbox(request.Context(), event, idempotencyKey, fmt.Sprintf("%x", hash[:]))
		} else {
			event, created, err = idempotentStore.CreateIdempotent(request.Context(), event, idempotencyKey, fmt.Sprintf("%x", hash[:]))
		}
		if errors.Is(err, events.ErrIdempotencyConflict) {
			writeError(writer, http.StatusConflict, err.Error())
			return
		}
		if err != nil {
			writeError(writer, http.StatusInternalServerError, "could not store idempotent event")
			return
		}
	} else {
		if outboxStore, ok := h.store.(events.OutboxStore); ok {
			err = outboxStore.CreateWithOutbox(request.Context(), event)
		} else {
			err = h.store.Create(request.Context(), event)
		}
		if err != nil {
			writeError(writer, http.StatusInternalServerError, "could not store event")
			return
		}
	}

	status := http.StatusCreated
	if !created {
		status = http.StatusOK
	}
	writeJSON(writer, status, event)
}

type createDestinationRequest struct {
	Name string `json:"name"`
	URL  string `json:"url"`
}

func (h *Handler) destinations(writer http.ResponseWriter, request *http.Request) {
	destinationStore, ok := h.store.(events.DestinationStore)
	if !ok {
		writeError(writer, http.StatusNotImplemented, "destinations are not supported by this store")
		return
	}
	tenantID := tenantIDFromContext(request.Context())
	switch request.Method {
	case http.MethodPost:
		body, err := io.ReadAll(io.LimitReader(request.Body, 1<<16+1))
		if err != nil || len(body) > 1<<16 {
			writeError(writer, http.StatusBadRequest, "could not read request body")
			return
		}
		var input createDestinationRequest
		decoder := json.NewDecoder(bytes.NewReader(body))
		decoder.DisallowUnknownFields()
		if err := decoder.Decode(&input); err != nil {
			writeError(writer, http.StatusBadRequest, "request body must be valid JSON")
			return
		}
		destinationURL, err := url.ParseRequestURI(strings.TrimSpace(input.URL))
		if err != nil || (destinationURL.Scheme != "http" && destinationURL.Scheme != "https") || destinationURL.Host == "" {
			writeError(writer, http.StatusBadRequest, "destination URL must be a valid http or https URL")
			return
		}
		id, err := events.NewID()
		if err != nil {
			writeError(writer, http.StatusInternalServerError, "could not create destination")
			return
		}
		destination := events.Destination{
			ID: id, TenantID: tenantID, Name: strings.TrimSpace(input.Name), URL: strings.TrimSpace(input.URL), Enabled: true, CreatedAt: time.Now().UTC(),
		}
		if err := events.ValidateDestination(destination); err != nil {
			writeError(writer, http.StatusBadRequest, err.Error())
			return
		}
		if err := destinationStore.CreateDestination(request.Context(), destination); err != nil {
			writeError(writer, http.StatusInternalServerError, "could not store destination")
			return
		}
		writeJSON(writer, http.StatusCreated, destination)
	case http.MethodGet:
		destinations, err := destinationStore.ListDestinations(request.Context(), tenantID)
		if err != nil {
			writeError(writer, http.StatusInternalServerError, "could not list destinations")
			return
		}
		writeJSON(writer, http.StatusOK, destinations)
	default:
		writeError(writer, http.StatusMethodNotAllowed, "method not allowed")
	}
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
