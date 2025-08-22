package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"sync-contact-svc/internal/config"
	"sync-contact-svc/internal/consts"
	"sync-contact-svc/internal/database"
	"sync-contact-svc/internal/env"
	"sync-contact-svc/internal/kafka"
	"sync-contact-svc/internal/scheduler"
	"sync-contact-svc/internal/worker"

	"go.uber.org/zap"
)

func main() {
	args := os.Args
	cmd := "serve"
	if len(args) > 1 {
		cmd = args[1]
	}

	switch cmd {
	case "serve":
		startApp()
	default:
		log.Fatalf("Unknown command: %s", cmd)
	}
}

func startApp() {
	cfg := config.Config{
		APIConfig: &config.APIConfig{
			VLOBaseURL: env.GetString("VLO_API_BASE_URL", "https://api.vlocorp.com"),
			VLOAPIKey:  env.GetString("VLO_API_KEY", ""),
			Timeout:    env.GetInt("VLO_API_TIMEOUT", 30),
		},
		KafkaConfig: &config.KafkaConfig{
			Brokers:      env.GetString("KAFKA_BROKERS", "localhost:9092"),
			ContactTopic: env.GetString("KAFKA_CONTACT_TOPIC", consts.CONTACT_TOPIC),
			FraudTopic:   env.GetString("KAFKA_FRAUD_TOPIC", consts.FRAUD_TOPIC),
			CSVTopic:     env.GetString("CSV_KAFKA_TOPIC", "vlo_contact.new.spam.files"),
			CSVGroupID:   env.GetString("CSV_KAFKA_GROUP_ID", "sync-contact-svc-csv-consumer"),
		},
		ServerConfig: &config.ServerConfig{
			Port: env.GetInt("PORT", 4000),
			Env:  env.GetString("ENV", "development"),
		},
		CSVConfig: &config.CSVConfig{
			CSVDirectory:    env.GetString("CSV_DIRECTORY", "./csv"),
			BackupDirectory: env.GetString("CSV_BACKUP_DIRECTORY", "./csv/backup"),
			PollInterval:    env.GetDuration("CSV_POLL_INTERVAL", 10*time.Second),
		},
		Version: env.GetString("SERVICE_VERSION", "1.0.0"),
		Env:     env.GetString("ENV", "development"),
	}

	logger := zap.Must(zap.NewProduction()).Sugar()
	defer logger.Sync()

	// Initialize database connection
	if err := database.Init(); err != nil {
		logger.Fatalw("failed to initialize database", "error", err)
	}
	defer database.Close()

	// Create Kafka producer first

	// Create Kafka producer
	producerConfig := kafka.ProducerConfig{
		Brokers:      cfg.KafkaConfig.Brokers,
		ContactTopic: cfg.KafkaConfig.ContactTopic,
		FraudTopic:   cfg.KafkaConfig.FraudTopic,
	}
	kafkaProducer := kafka.NewProducer(logger, producerConfig)
	defer kafkaProducer.Close()

	// Create and start scheduler with Kafka producer
	sched := scheduler.NewScheduler(kafkaProducer, &cfg)
	defer sched.Stop()
	logger.Info("Started scheduler")

	worker.DoCheckHasNewSpamData(kafkaProducer, &config.Config{
		KafkaConfig: &config.KafkaConfig{
			CSVTopic: cfg.KafkaConfig.CSVTopic,
		},
	})
	logger.Info("Started worker")

	// Create CSV consumer
	consumerConfig := kafka.ConsumerConfig{
		Brokers:      strings.Split(cfg.KafkaConfig.Brokers, ","),
		Topic:        cfg.KafkaConfig.CSVTopic,
		GroupID:      cfg.KafkaConfig.CSVGroupID,
		CSVDirectory: cfg.CSVConfig.CSVDirectory,
		ContactTopic: cfg.KafkaConfig.ContactTopic,
		FraudTopic:   cfg.KafkaConfig.FraudTopic,
	}
	csvConsumer := kafka.NewConsumer(logger, consumerConfig)
	defer csvConsumer.Close()

	// Start CSV consumer in background
	consumerCtx, consumerCancel := context.WithCancel(context.Background())
	defer consumerCancel()

	// Create a channel to signal consumer shutdown
	consumerDone := make(chan error, 1)

	// Start the consumer in a goroutine
	go func() {
		defer close(consumerDone)
		if err := csvConsumer.Start(consumerCtx); err != nil {
			if err == context.Canceled {
				logger.Info("CSV consumer stopped gracefully")
			} else {
				logger.Errorw("CSV consumer error", "error", err)
			}
		}
	}()

	// Give the consumer a moment to start up
	time.Sleep(100 * time.Millisecond)

	// Handle shutdown signals
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)

	// Handle shutdown signals in another goroutine
	go func() {
		sig := <-sigChan
		logger.Infow("Received shutdown signal", "signal", sig.String())
		consumerCancel()
	}()

	// Start the application
	app := &application{
		config:        cfg,
		logger:        logger,
		kafkaProducer: kafkaProducer,
	}

	mux := app.mount()

	// Start the server in a goroutine
	serverErr := make(chan error, 1)
	go func() {
		if err := app.run(mux); err != nil {
			serverErr <- err
		}
	}()

	// Wait for either server error or shutdown signal
	select {
	case err := <-serverErr:
		logger.Errorw("Server error", "error", err)
		// Cancel consumer context to stop consumer
		consumerCancel()
		// Wait for consumer to finish
		<-consumerDone
		logger.Fatalw("Server exited with error", "error", err)
	case <-sigChan:
		logger.Info("Shutdown signal received")
		// Cancel consumer context to stop consumer
		consumerCancel()
		// Wait for consumer to finish
		<-consumerDone
		logger.Info("Application shutdown complete")
	}
}
