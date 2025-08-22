package main

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"sync-contact-svc/internal/config"
	"sync-contact-svc/internal/csv"
	"sync-contact-svc/internal/env"
	"sync-contact-svc/internal/kafka"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
	"github.com/go-chi/cors"

	"go.uber.org/zap"
)

type application struct {
	config        config.Config
	logger        *zap.SugaredLogger
	wg            sync.WaitGroup
	csvWatcher    *csv.Watcher
	kafkaProducer *kafka.Producer
}

func (app *application) mount() http.Handler {
	r := chi.NewRouter()

	r.Use(middleware.RequestID)
	r.Use(middleware.RealIP)
	r.Use(middleware.Logger)
	r.Use(middleware.Recoverer)
	r.Use(cors.Handler(cors.Options{
		AllowedOrigins:   []string{env.GetString("CORS_ALLOWED_ORIGIN", "*")},
		AllowedMethods:   []string{"GET", "POST", "PUT", "DELETE", "OPTIONS"},
		AllowedHeaders:   []string{"Accept", "Authorization", "Content-Type", "X-CSRF-Token"},
		ExposedHeaders:   []string{"Link"},
		AllowCredentials: false,
		MaxAge:           300,
	}))

	r.Use(middleware.Timeout(60 * time.Second))

	r.Get("/health", app.healthCheckHandler)
	r.Get("/status", app.statusHandler)
	r.Get("/consumer/status", app.consumerStatusHandler)

	// Manual trigger endpoints
	r.Post("/trigger/check-csv", app.triggerCSVCheckHandler)

	return r
}

func (app *application) run(mux http.Handler) error {
	_, cancel := context.WithCancel(context.Background())
	defer cancel()

	srv := &http.Server{
		Addr:         fmt.Sprintf(":%d", app.config.ServerConfig.Port),
		Handler:      mux,
		WriteTimeout: time.Second * 30,
		ReadTimeout:  time.Second * 10,
		IdleTimeout:  time.Minute,
	}

	shutdown := make(chan error)

	// Handle shutdown signal
	go app.handleShutdown(srv, cancel, shutdown)

	// Start CSV watcher - DISABLED: Using Kafka consumer instead
	// if err := app.startCSVWatcher(ctx); err != nil {
	// 	return fmt.Errorf("failed to start CSV watcher: %w", err)
	// }

	app.logger.Info("Server started", "port", app.config.ServerConfig.Port)

	err := srv.ListenAndServe()
	if !errors.Is(err, http.ErrServerClosed) {
		return err
	}

	err = <-shutdown
	if err != nil {
		return err
	}

	app.logger.Info("Server stopped")
	return nil
}

func (app *application) handleShutdown(srv *http.Server, cancel context.CancelFunc, done chan<- error) {
	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	s := <-quit

	app.logger.Info("Signal caught", "signal", s.String())

	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer shutdownCancel()

	// Stop HTTP server
	if err := srv.Shutdown(shutdownCtx); err != nil {
		done <- err
		return
	}

	// Stop CSV watcher - DISABLED: Using Kafka consumer instead
	// if app.csvWatcher != nil {
	// 	if err := app.csvWatcher.Stop(); err != nil {
	// 		app.logger.Errorw("Failed to stop CSV watcher", "error", err)
	// 	}
	// }

	// Close Kafka producer
	if app.kafkaProducer != nil {
		if err := app.kafkaProducer.Close(); err != nil {
			app.logger.Errorw("Failed to close Kafka producer", "error", err)
		}
	}

	// Cancel background workers
	cancel()

	app.logger.Info("Completing background tasks")

	// Wait for background goroutines to finish
	app.wg.Wait()

	done <- nil
}

func (app *application) startCSVWatcher(ctx context.Context) error {
	watcherConfig := csv.WatcherConfig{
		WatchDirectory:  app.config.CSVConfig.CSVDirectory,
		BackupDirectory: app.config.CSVConfig.BackupDirectory,
		PollInterval:    app.config.CSVConfig.PollInterval,
		FileHandler:     app.handleCSVFile,
	}

	watcher, err := csv.NewWatcher(app.logger, watcherConfig)
	if err != nil {
		return fmt.Errorf("failed to create CSV watcher: %w", err)
	}

	app.csvWatcher = watcher

	// Start watcher in background
	app.background(func() {
		if err := app.csvWatcher.Start(ctx); err != nil {
			app.logger.Errorw("CSV watcher error", "error", err)
		}
	})

	return nil
}

func (app *application) handleCSVFile(result *csv.ParseResult, sourceFile string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	return app.kafkaProducer.PublishCSVData(ctx, result, sourceFile)
}

func (app *application) background(fn func()) {
	app.wg.Add(1)
	go func() {
		defer app.wg.Done()
		fn()
	}()
}
