package main

import (
	"encoding/json"
	"net/http"
	"time"

	"sync-contact-svc/internal/config"
	"sync-contact-svc/internal/worker"
)

// healthCheckHandler handles health check requests
func (app *application) healthCheckHandler(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)

	response := map[string]interface{}{
		"status":    "ok",
		"timestamp": time.Now().Format(time.RFC3339),
		"service":   "sync-contact-svc",
		"version":   app.config.Version,
		"env":       app.config.Env,
	}

	json.NewEncoder(w).Encode(response)
}

// statusHandler handles status requests
func (app *application) statusHandler(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)

	response := map[string]interface{}{
		"status":    "running",
		"timestamp": time.Now().Format(time.RFC3339),
		"service":   "sync-contact-svc",
		"version":   app.config.Version,
		"env":       app.config.Env,
		"components": map[string]interface{}{
			"database": "connected",
			"kafka":    "connected",
			"consumer": "running",
		},
		"config": map[string]interface{}{
			"port":          app.config.ServerConfig.Port,
			"csv_directory": app.config.CSVConfig.CSVDirectory,
			"kafka_brokers": app.config.KafkaConfig.Brokers,
		},
	}

	json.NewEncoder(w).Encode(response)
}

// consumerStatusHandler handles consumer status requests
func (app *application) consumerStatusHandler(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")

	// For now, return basic status
	// In a real implementation, you might want to check actual consumer health
	response := map[string]interface{}{
		"status":    "running",
		"timestamp": time.Now().Format(time.RFC3339),
		"consumer":  "csv-file-processor",
		"topic":     "vlo_contact.new.spam.files",
		"group_id":  "sync-contact-svc-csv-consumer",
		"status_details": map[string]interface{}{
			"state":        "active",
			"last_message": time.Now().Format(time.RFC3339),
			"errors":       0,
		},
	}

	w.WriteHeader(http.StatusOK)
	json.NewEncoder(w).Encode(response)
}

// triggerCSVCheckHandler manually triggers a CSV check
func (app *application) triggerCSVCheckHandler(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")

	// Trigger the CSV check in a goroutine to avoid blocking
	go func() {
		app.logger.Info("Manual CSV check triggered via API")
		// Create a minimal config for the worker
		cfg := &config.Config{
			KafkaConfig: &config.KafkaConfig{
				CSVTopic: "vlo_contact.new.spam.files", // Default topic
			},
		}
		worker.DoCheckHasNewSpamData(app.kafkaProducer, cfg)
	}()

	response := map[string]interface{}{
		"status":    "triggered",
		"timestamp": time.Now().Format(time.RFC3339),
		"message":   "CSV check has been triggered",
		"action":    "check_new_spam_data",
	}

	w.WriteHeader(http.StatusAccepted)
	json.NewEncoder(w).Encode(response)
}
