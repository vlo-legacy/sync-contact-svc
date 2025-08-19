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

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
	"github.com/go-chi/cors"
	"gitlab.osdev.cloud/f19/vlo/be/sync-contact-svc/internal/csv"
	"gitlab.osdev.cloud/f19/vlo/be/sync-contact-svc/internal/env"
	"gitlab.osdev.cloud/f19/vlo/be/sync-contact-svc/internal/kafka"
	"go.uber.org/zap"
)

type application struct {
	config        config
	logger        *zap.SugaredLogger
	wg            sync.WaitGroup
	csvWatcher    *csv.Watcher
	kafkaProducer *kafka.Producer
}

type config struct {
	port         int
	env          string
	version      string
	csvDir       string
	backupDir    string
	pollInterval time.Duration
	kafkaCfg     kafkaConfig
}

type kafkaConfig struct {
	brokers      []string
	contactTopic string
	fraudTopic   string
}

func (cf *config) getAddr() string {
	return fmt.Sprintf(":%d", cf.port)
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

	return r
}

func (app *application) run(mux http.Handler) error {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	srv := &http.Server{
		Addr:         app.config.getAddr(),
		Handler:      mux,
		WriteTimeout: time.Second * 30,
		ReadTimeout:  time.Second * 10,
		IdleTimeout:  time.Minute,
	}

	shutdown := make(chan error)

	// Handle shutdown signal
	go app.handleShutdown(srv, cancel, shutdown)

	// Start CSV watcher
	if err := app.startCSVWatcher(ctx); err != nil {
		return fmt.Errorf("failed to start CSV watcher: %w", err)
	}

	app.logger.Infow("server has started", "addr", app.config.getAddr(), "env", app.config.env)

	err := srv.ListenAndServe()
	if !errors.Is(err, http.ErrServerClosed) {
		return err
	}

	err = <-shutdown
	if err != nil {
		return err
	}

	app.logger.Infow("server has stopped", "addr", app.config.getAddr(), "env", app.config.env)

	return nil
}

func (app *application) handleShutdown(srv *http.Server, cancel context.CancelFunc, done chan<- error) {
	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	s := <-quit

	app.logger.Infow("signal caught", "signal", s.String())

	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer shutdownCancel()

	// Stop HTTP server
	if err := srv.Shutdown(shutdownCtx); err != nil {
		done <- err
		return
	}

	// Stop CSV watcher
	if app.csvWatcher != nil {
		if err := app.csvWatcher.Stop(); err != nil {
			app.logger.Errorw("failed to stop CSV watcher", "error", err)
		}
	}

	// Close Kafka producer
	if app.kafkaProducer != nil {
		if err := app.kafkaProducer.Close(); err != nil {
			app.logger.Errorw("failed to close Kafka producer", "error", err)
		}
	}

	// Cancel background workers
	cancel()

	app.logger.Infow("completing background tasks", "addr", app.config.getAddr(), "env", app.config.env)

	// Wait for background goroutines to finish
	app.wg.Wait()

	done <- nil
}

func (app *application) startCSVWatcher(ctx context.Context) error {
	watcherConfig := csv.WatcherConfig{
		WatchDirectory:  app.config.csvDir,
		BackupDirectory: app.config.backupDir,
		PollInterval:    app.config.pollInterval,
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
