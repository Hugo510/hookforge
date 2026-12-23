package main

import (
	"context"
	"database/sql"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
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

	workerCtx, stopWorker := context.WithCancel(context.Background())
	workerDone := make(chan struct{})
	if cfg.SigningSecret != "" {
		go func() {
			defer close(workerDone)
			client := events.WebhookClient()
			defer client.CloseIdleConnections()
			worker := events.Worker{Store: store.(events.DeliveryStore), Client: client, Secret: cfg.SigningSecret, Breaker: events.NewCircuitBreaker()}
			var group sync.WaitGroup
			for i := 0; i < cfg.Workers; i++ {
				group.Go(func() { worker.Run(workerCtx) })
			}
			group.Wait()
		}()
	} else {
		close(workerDone)
		slog.Warn("delivery worker disabled; configure HOOKFORGE_SIGNING_SECRET")
	}
	defer func() { stopWorker(); <-workerDone }()

	server := &http.Server{
		Addr:              cfg.Address,
		Handler:           api.NewHandlerWithAuth(store, api.AuthConfig{APIKey: cfg.APIKey, TenantID: cfg.TenantID, Users: cfg.Users, RateLimit: cfg.RateLimit}),
		ReadHeaderTimeout: 5 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
	serverErrors := make(chan error, 1)
	go func() {
		slog.Info("hookforge listening", "address", cfg.Address, "environment", cfg.Environment)
		serverErrors <- server.ListenAndServe()
	}()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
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
