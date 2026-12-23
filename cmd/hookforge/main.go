package main

import (
	"context"
	"database/sql"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"time"

	"github.com/Hugo510/hookforge/internal/api"
	"github.com/Hugo510/hookforge/internal/config"
	"github.com/Hugo510/hookforge/internal/events"
)

func main() {
	if err := run(); err != nil {
		slog.Error("hookforge stopped", "error", err)
		os.Exit(1)
	}
}

func run() error {
	cfg, err := config.Load()
	if err != nil {
		return err
	}

	store := events.Store(events.NewMemoryStore())
	var db *sql.DB
	if cfg.DatabaseURL != "" {
		db, err = sql.Open("pgx", cfg.DatabaseURL)
		if err != nil {
			return err
		}
		defer db.Close()

		databaseCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := db.PingContext(databaseCtx); err != nil {
			return err
		}
		if err := events.Migrate(databaseCtx, db); err != nil {
			return err
		}
		store = events.NewPostgresStore(db)
		slog.Info("using PostgreSQL event store")
	} else {
		slog.Warn("DATABASE_URL is not configured; using in-memory event store")
	}

	server := &http.Server{
		Addr:              cfg.Address,
		Handler:           api.NewHandlerWithAuth(store, api.AuthConfig{APIKey: cfg.APIKey, TenantID: cfg.TenantID, Users: cfg.Users}),
		ReadHeaderTimeout: 5 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
	serverErrors := make(chan error, 1)
	go func() {
		slog.Info("hookforge listening", "address", cfg.Address, "environment", cfg.Environment)
		serverErrors <- server.ListenAndServe()
	}()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	select {
	case err := <-serverErrors:
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	case <-ctx.Done():
		slog.Info("shutdown signal received")
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
	defer cancel()
	return server.Shutdown(shutdownCtx)
}
