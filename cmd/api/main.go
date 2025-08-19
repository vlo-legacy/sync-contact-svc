package main

import (
	"log"
	"os"
	"strings"
	"time"

	"gitlab.osdev.cloud/f19/vlo/be/sync-contact-svc/internal/consts"
	"gitlab.osdev.cloud/f19/vlo/be/sync-contact-svc/internal/env"
	"gitlab.osdev.cloud/f19/vlo/be/sync-contact-svc/internal/kafka"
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
	cfg := config{
		port:         env.GetInt("PORT", 4000),
		env:          env.GetString("ENV", "development"),
		version:      env.GetString("SERVICE_VERSION", "1.0.0"),
		csvDir:       env.GetString("CSV_DIRECTORY", "./csv"),
		backupDir:    env.GetString("CSV_BACKUP_DIRECTORY", "./csv/backup"),
		pollInterval: env.GetDuration("CSV_POLL_INTERVAL", 10*time.Second),
		kafkaCfg: kafkaConfig{
			brokers:      strings.Split(env.GetString("KAFKA_BROKERS", "localhost:9092"), ","),
			contactTopic: env.GetString("KAFKA_CONTACT_TOPIC", consts.CONTACT_TOPIC),
			fraudTopic:   env.GetString("KAFKA_FRAUD_TOPIC", consts.FRAUD_TOPIC),
		},
	}

	logger := zap.Must(zap.NewProduction()).Sugar()
	defer logger.Sync()

	// Create Kafka producer
	producerConfig := kafka.ProducerConfig{
		Brokers:      cfg.kafkaCfg.brokers,
		ContactTopic: cfg.kafkaCfg.contactTopic,
		FraudTopic:   cfg.kafkaCfg.fraudTopic,
	}
	kafkaProducer := kafka.NewProducer(logger, producerConfig)
	defer kafkaProducer.Close()

	app := &application{
		config:        cfg,
		logger:        logger,
		kafkaProducer: kafkaProducer,
	}

	mux := app.mount()
	if err := app.run(mux); err != nil {
		logger.Fatalw("server exited with error", "error", err)
	}
}
