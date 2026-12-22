package api

import (
	"context"
	"crypto/subtle"
	"net/http"
)

type AuthConfig struct {
	APIKey   string
	TenantID string
}

type contextKey string

const tenantContextKey contextKey = "tenant_id"

func (c AuthConfig) Require(next http.Handler) http.Handler {
	tenantID := c.TenantID
	if tenantID == "" {
		tenantID = "local"
	}
	return http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if c.APIKey != "" {
			provided := request.Header.Get("X-API-Key")
			if subtle.ConstantTimeCompare([]byte(provided), []byte(c.APIKey)) != 1 {
				writeError(writer, http.StatusUnauthorized, "valid X-API-Key is required")
				return
			}
		}
		request = request.WithContext(context.WithValue(request.Context(), tenantContextKey, tenantID))
		next.ServeHTTP(writer, request)
	})
}

func tenantIDFromContext(ctx context.Context) string {
	tenantID, _ := ctx.Value(tenantContextKey).(string)
	return tenantID
}
