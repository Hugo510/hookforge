package config

import (
	"encoding/json"
	"fmt"
	"os"
	"strconv"
	"time"

	"github.com/Hugo510/hookforge/internal/api"
)

// Config contains process-level configuration for hookforge.
type Config struct {
	Address         string
	APIKey          string
	DatabaseURL     string
	Environment     string
	TenantID        string
	ShutdownTimeout time.Duration
	Users           []api.User
}

// Load reads configuration from environment variables.
func Load() (Config, error) {
	port := valueOrDefault("PORT", "8080")
	if _, err := strconv.Atoi(port); err != nil {
		return Config{}, fmt.Errorf("PORT must be a number: %w", err)
	}

	shutdownTimeout, err := time.ParseDuration(valueOrDefault("SHUTDOWN_TIMEOUT", "10s"))
	if err != nil || shutdownTimeout <= 0 {
		return Config{}, fmt.Errorf("SHUTDOWN_TIMEOUT must be a positive duration")
	}

	var users []api.User
	if raw := os.Getenv("HOOKFORGE_USERS_JSON"); raw != "" {
		if err := json.Unmarshal([]byte(raw), &users); err != nil || len(users) == 0 {
			return Config{}, fmt.Errorf("invalid HOOKFORGE_USERS_JSON")
		}
		keys := make(map[string]bool)
		for _, user := range users {
			if user.Name == "" || user.TenantID == "" || user.APIKey == "" || keys[user.APIKey] || (user.Role != "admin" && user.Role != "producer" && user.Role != "reader") {
				return Config{}, fmt.Errorf("invalid or duplicate configured user")
			}
			keys[user.APIKey] = true
		}
	}
	return Config{
		Address:         ":" + port,
		APIKey:          os.Getenv("HOOKFORGE_API_KEY"),
		DatabaseURL:     os.Getenv("DATABASE_URL"),
		Environment:     valueOrDefault("APP_ENV", "development"),
		TenantID:        valueOrDefault("HOOKFORGE_TENANT_ID", "local"),
		ShutdownTimeout: shutdownTimeout,
		Users:           users,
	}, nil
}

func valueOrDefault(key, fallback string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return fallback
}
