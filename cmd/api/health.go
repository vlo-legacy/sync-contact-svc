package main

import (
	"encoding/json"
	"net/http"
	"time"
)

type healthResponse struct {
	Status      string `json:"status"`
	Environment string `json:"environment"`
	Version     string `json:"version"`
	Timestamp   string `json:"timestamp"`
}

type statusResponse struct {
	Service        string `json:"service"`
	Status         string `json:"status"`
	Environment    string `json:"environment"`
	Version        string `json:"version"`
	CSVDir         string `json:"csv_directory"`
	ContactTopic   string `json:"kafka_contact_topic"`
	FraudTopic     string `json:"kafka_fraud_topic"`
	Timestamp      string `json:"timestamp"`
}

func (app *application) healthCheckHandler(w http.ResponseWriter, r *http.Request) {
	response := healthResponse{
		Status:      "available",
		Environment: app.config.env,
		Version:     app.config.version,
		Timestamp:   time.Now().UTC().Format(time.RFC3339),
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	
	if err := json.NewEncoder(w).Encode(response); err != nil {
		app.logger.Errorw("failed to encode health response", "error", err)
	}
}

func (app *application) statusHandler(w http.ResponseWriter, r *http.Request) {
	response := statusResponse{
		Service:      "sync-contact-svc",
		Status:       "running",
		Environment:  app.config.env,
		Version:      app.config.version,
		CSVDir:       app.config.csvDir,
		ContactTopic: app.config.kafkaCfg.contactTopic,
		FraudTopic:   app.config.kafkaCfg.fraudTopic,
		Timestamp:    time.Now().UTC().Format(time.RFC3339),
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	
	if err := json.NewEncoder(w).Encode(response); err != nil {
		app.logger.Errorw("failed to encode status response", "error", err)
	}
}
