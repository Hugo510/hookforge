package api

import (
	"context"
	"crypto/subtle"
	"net/http"
)

type AuthConfig struct {
	APIKey    string
	TenantID  string
	Users     []User
	RateLimit int
}

// User is a configured API principal with a tenant and an explicit role.
type User struct {
	Name     string `json:"name"`
	APIKey   string `json:"api_key"`
	TenantID string `json:"tenant_id"`
	Role     string `json:"role"`
}

type contextKey string

const tenantContextKey contextKey = "tenant_id"

func (c AuthConfig) Require(next http.Handler) http.Handler {
	tenantID := c.TenantID
	if tenantID == "" {
		tenantID = "local"
	}
	return http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		resolvedTenant, role := tenantID, "admin"
		if len(c.Users) > 0 {
			found := false
			provided := request.Header.Get("X-API-Key")
			for _, user := range c.Users {
				if user.APIKey != "" && subtle.ConstantTimeCompare([]byte(provided), []byte(user.APIKey)) == 1 {
					resolvedTenant, role, found = user.TenantID, user.Role, true
				}
			}
			if !found {
				writeError(writer, http.StatusUnauthorized, "valid X-API-Key is required")
				return
			}
		} else if c.APIKey != "" {
			provided := request.Header.Get("X-API-Key")
			if subtle.ConstantTimeCompare([]byte(provided), []byte(c.APIKey)) != 1 {
				writeError(writer, http.StatusUnauthorized, "valid X-API-Key is required")
				return
			}
		}
		if role != "admin" && (role != "reader" || request.Method != http.MethodGet) && (role != "producer" || request.Method != http.MethodPost || request.URL.Path != "/v1/events") {
			writeError(writer, http.StatusForbidden, "permission denied")
			return
		}
		request = request.WithContext(context.WithValue(request.Context(), tenantContextKey, resolvedTenant))
		next.ServeHTTP(writer, request)
	})
}

func tenantIDFromContext(ctx context.Context) string {
	tenantID, _ := ctx.Value(tenantContextKey).(string)
	return tenantID
}
