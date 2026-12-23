package api

import (
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/Hugo510/hookforge/internal/events"
)

func TestConfiguredRoles(t *testing.T) {
	h := NewHandlerWithAuth(events.NewMemoryStore(), AuthConfig{Users: []User{
		{Name: "reader", APIKey: "read", TenantID: "t", Role: "reader"},
		{Name: "producer", APIKey: "write", TenantID: "t", Role: "producer"},
	}})
	for _, tc := range []struct {
		key, method, path, body string
		status                  int
	}{
		{"read", "GET", "/v1/deliveries", "", 200},
		{"read", "POST", "/v1/events", "{}", 403},
		{"write", "GET", "/metrics", "", 403},
		{"write", "POST", "/v1/events", `{"type":"test","data":{}}`, 201},
		{"bad", "GET", "/v1/deliveries", "", 401},
	} {
		req := httptest.NewRequest(tc.method, tc.path, strings.NewReader(tc.body))
		req.Header.Set("X-API-Key", tc.key)
		w := httptest.NewRecorder()
		h.ServeHTTP(w, req)
		if w.Code != tc.status {
			t.Errorf("%s %s: %d, want %d", tc.method, tc.path, w.Code, tc.status)
		}
	}
}
