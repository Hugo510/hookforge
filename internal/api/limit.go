package api

import (
	"net/http"
	"strconv"
	"sync"
	"time"
)

type tenantWindow struct {
	minute int64
	count  int
}

// Fixed-window limits are shared across endpoints within the API process.
type tenantLimiter struct {
	mu      sync.Mutex
	limit   int
	windows map[string]tenantWindow
}

func (l *tenantLimiter) wrap(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if l.limit <= 0 {
			next.ServeHTTP(w, r)
			return
		}
		now := time.Now().Unix()
		tenant := tenantIDFromContext(r.Context())
		l.mu.Lock()
		window := l.windows[tenant]
		if window.minute != now/60 {
			window = tenantWindow{minute: now / 60}
		}
		allowed := window.count < l.limit
		if allowed {
			window.count++
		}
		l.windows[tenant] = window
		l.mu.Unlock()
		if !allowed {
			w.Header().Set("Retry-After", strconv.FormatInt(60-now%60, 10))
			writeError(w, http.StatusTooManyRequests, "tenant rate limit exceeded")
			return
		}
		next.ServeHTTP(w, r)
	})
}
