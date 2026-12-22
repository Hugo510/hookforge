package config

import (
	"fmt"
	"os"
	"strconv"
	"time"
)

// Config contains process-level configuration for hookforge.
type Config struct {
	Address         string
	APIKey          string
	DatabaseURL     string
	Environment     string
	TenantID        string
	ShutdownTimeout time.Duration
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

	return Config{
		Address:         ":" + port,
		APIKey:          os.Getenv("HOOKFORGE_API_KEY"),
		DatabaseURL:     os.Getenv("DATABASE_URL"),
		Environment:     valueOrDefault("APP_ENV", "development"),
		TenantID:        valueOrDefault("HOOKFORGE_TENANT_ID", "local"),
		ShutdownTimeout: shutdownTimeout,
	}, nil
}

func valueOrDefault(key, fallback string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return fallback
}
