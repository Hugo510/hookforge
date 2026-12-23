package api

import (
	"github.com/Hugo510/hookforge/internal/events"
	"net/http/httptest"
	"testing"
)

func TestTenantRateLimit(t *testing.T) {
	h := NewHandlerWithAuth(events.NewMemoryStore(), AuthConfig{RateLimit: 1, Users: []User{
		{Name: "one", APIKey: "a", TenantID: "one", Role: "admin"},
		{Name: "same", APIKey: "b", TenantID: "one", Role: "reader"},
		{Name: "two", APIKey: "c", TenantID: "two", Role: "admin"},
	}})
	for _, tc := range []struct {
		key, path string
		status    int
	}{
		{"a", "/v1/deliveries?limit=1", 200},
		{"b", "/v1/destinations", 429},
		{"c", "/v1/deliveries", 200},
	} {
		req := httptest.NewRequest("GET", tc.path, nil)
		req.Header.Set("X-API-Key", tc.key)
		w := httptest.NewRecorder()
		h.ServeHTTP(w, req)
		if w.Code != tc.status {
			t.Fatalf("%s: %d, want %d", tc.key, w.Code, tc.status)
		}
		if tc.status == 429 && w.Header().Get("Retry-After") == "" {
			t.Fatal("missing Retry-After")
		}
	}
}
