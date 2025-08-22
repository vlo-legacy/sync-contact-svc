package config

import (
	"sync-contact-svc/internal/env"
	"time"
)

type Config struct {
	APIConfig    *APIConfig
	KafkaConfig  *KafkaConfig
	ServerConfig *ServerConfig
	CSVConfig    *CSVConfig
	Version      string
	Env          string
}

// APIConfig holds configuration for external API calls
type APIConfig struct {
	VLOBaseURL string
	VLOAPIKey  string
	Timeout    int // in seconds
}

// ServerConfig holds configuration for the HTTP server
type ServerConfig struct {
	Port int
	Env  string
}

// CSVConfig holds configuration for CSV processing
type CSVConfig struct {
	CSVDirectory    string
	BackupDirectory string
	PollInterval    time.Duration
}

type KafkaConfig struct {
	Brokers      string
	ContactTopic string
	FraudTopic   string
	CSVTopic     string
	CSVGroupID   string
}

// GetAPIConfig returns the API configuration from environment variables
func GetAPIConfig() APIConfig {
	return APIConfig{
		VLOBaseURL: env.GetString("VLO_API_BASE_URL", "https://api.vlocorp.com"),
		VLOAPIKey:  env.GetString("VLO_API_KEY", "c2nJPwGaDQXLKa1mGaYilItkbAjZHzLeb6cjuyri"),
		Timeout:    env.GetInt("VLO_API_TIMEOUT", 30),
	}
}

func GetKafkaConfig() KafkaConfig {
	return KafkaConfig{
		Brokers:      env.GetString("KAFKA_BROKERS", "localhost:9092"),
		ContactTopic: env.GetString("KAFKA_CONTACT_TOPIC", "vlo_contact.new.spam.files"),
		FraudTopic:   env.GetString("KAFKA_FRAUD_TOPIC", "vlo_fraud.new.spam.files"),
		CSVTopic:     env.GetString("CSV_KAFKA_TOPIC", "vlo_contact.new.spam.files"),
		CSVGroupID:   env.GetString("CSV_KAFKA_GROUP_ID", "sync-contact-svc-csv-consumer"),
	}
}
