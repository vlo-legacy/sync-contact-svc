package worker

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"time"

	"sync-contact-svc/internal/config"
	"sync-contact-svc/internal/database"
	"sync-contact-svc/internal/kafka"
	"sync-contact-svc/internal/models"
)

func DoCheckHasNewSpamData(producer *kafka.Producer, cfg *config.Config) {

	if cfg == nil {
		cfg = &config.Config{
			KafkaConfig: &config.KafkaConfig{},
		}
	}

	timeCheck := GetLastTimeCheck()

	hasNewSpamData := CallCheckHasNewSpamData(timeCheck)

	// Record the check status (we'll update the count after getting the list)
	if err := database.InsertOrUpdateSyncCheckStatus(hasNewSpamData, 0); err != nil {
		// Log error but continue processing
		// TODO: Add proper logging
	}

	if hasNewSpamData {
		CallGetListSpam(timeCheck, producer, cfg)
	}
}

func GetLastTimeCheck() time.Time {
	return database.GetLastTimeCheck()
}

func CallCheckHasNewSpamData(timeCheck time.Time) bool {
	// Get API configuration
	apiConfig := config.GetAPIConfig()

	// Format the time for the API call
	lastUpdated := timeCheck.Format("2025-01-02T00:00:00Z")

	// Create the API URL
	url := fmt.Sprintf("%s/api/v2/blacklist/has-new?last_updated=%s", apiConfig.VLOBaseURL, lastUpdated)

	// Create HTTP request
	req, err := http.NewRequest("GET", url, nil)
	if err != nil {
		// TODO: Add proper logging
		fmt.Printf("Error creating request: %v\n", err)
		return false
	}

	// Add required headers
	req.Header.Set("X-API-KEY", apiConfig.VLOAPIKey)
	req.Header.Set("Content-Type", "application/json")

	// Make the HTTP request
	client := &http.Client{Timeout: time.Duration(apiConfig.Timeout) * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		// TODO: Add proper logging
		fmt.Printf("Error making request: %v\n", err)
		return false
	}
	defer resp.Body.Close()

	// Read response body
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		// TODO: Add proper logging
		fmt.Printf("Error reading response: %v\n", err)
		return false
	}

	// Check if request was successful
	if resp.StatusCode != http.StatusOK {
		// TODO: Add proper logging
		fmt.Printf("API request failed with status: %d, body: %s\n", resp.StatusCode, string(body))
		return false
	}

	// Parse the response
	var apiResponse struct {
		Code    int    `json:"code"`
		Message string `json:"message"`
		Data    bool   `json:"data"`
	}

	fmt.Println("body", string(body))

	if err := json.Unmarshal(body, &apiResponse); err != nil {
		// TODO: Add proper logging
		fmt.Printf("Error parsing response: %v, body: %s\n", err, string(body))
		return false
	}

	return apiResponse.Data
}

func CallGetListSpam(timeCheck time.Time, producer *kafka.Producer, cfg *config.Config) {
	// Get API configuration
	apiConfig := config.GetAPIConfig()

	// Format the time for the API call
	lastUpdated := timeCheck.Format("2025-01-02T00:00:00Z")

	// Create the API URL for getting new CSV file information
	url := fmt.Sprintf("%s/api/v2/blacklist/new-data?last_updated=%s", apiConfig.VLOBaseURL, lastUpdated)

	// Create HTTP request
	req, err := http.NewRequest("GET", url, nil)
	if err != nil {
		fmt.Printf("Error creating request for CSV files: %v\n", err)
		return
	}

	// Add required headers
	req.Header.Set("X-API-KEY", apiConfig.VLOAPIKey)
	req.Header.Set("Content-Type", "application/json")

	// Make the HTTP request
	client := &http.Client{Timeout: time.Duration(apiConfig.Timeout) * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		fmt.Printf("Error making request for CSV files: %v\n", err)
		return
	}
	defer resp.Body.Close()

	// Read response body
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		fmt.Printf("Error reading CSV files response: %v\n", err)
		return
	}

	// Check if request was successful
	if resp.StatusCode != http.StatusOK {
		fmt.Printf("API request for CSV files failed with status: %d, body: %s\n", resp.StatusCode, string(body))
		return
	}

	// Parse the response
	var csvFilesResponse struct {
		Code    int    `json:"code"`
		Message string `json:"message"`
		Data    struct {
			HasNewData   bool `json:"has_new_data"`
			NewDataCount int  `json:"new_data_count"`
			NewData      []struct {
				Name         string `json:"name"`
				LastModified string `json:"last_modified"`
				DownloadURL  string `json:"download_url"`
			} `json:"new_data"`
		} `json:"data"`
	}

	fmt.Printf("CSV files response: %s\n", string(body))

	if err := json.Unmarshal(body, &csvFilesResponse); err != nil {
		fmt.Printf("Error parsing CSV files response: %v, body: %s\n", err, string(body))
		return
	}

	// Process the CSV file information
	csvCount := csvFilesResponse.Data.NewDataCount
	fmt.Printf("Found %d new CSV files\n", csvCount)

	// Get the latest sync check status ID
	syncStatus, err := database.GetLastSyncCheckStatus()
	if err != nil {
		fmt.Printf("Error getting sync check status: %v\n", err)
		return
	}

	// Update the database with the actual count and mark as processed
	if err := database.InsertOrUpdateSyncCheckStatus(true, csvCount); err != nil {
		fmt.Printf("Error updating database with CSV count: %v\n", err)
	}

	// Process the CSV file information
	totalRowCount := 0
	for i, fileInfo := range csvFilesResponse.Data.NewData {
		fmt.Printf("File %d: %s (modified: %s)\n", i+1, fileInfo.Name, fileInfo.LastModified)
		fmt.Printf("  Download URL: %s\n", fileInfo.DownloadURL)

		// Parse the last modified time
		lastModified, err := time.Parse("2006-01-02T15:04:05.000000Z", fileInfo.LastModified)
		if err != nil {
			fmt.Printf("Error parsing last modified time: %v\n", err)
			continue
		}

		// Store CSV file in database
		csvFile, err := database.InsertSyncCSVFile(syncStatus.ID, fileInfo.Name, fileInfo.DownloadURL, lastModified)
		if err != nil {
			fmt.Printf("Error storing CSV file: %v\n", err)
			continue
		}

		// Push to Kafka topic
		if producer != nil && cfg != nil && cfg.KafkaConfig != nil {
			event := models.CSVFileEvent{
				Operation: "create",
				Data:      *csvFile,
				Source:    "sync-contact-svc",
				Timestamp: time.Now(),
			}

			eventJSON, err := json.Marshal(event)
			if err != nil {
				fmt.Printf("Error marshaling CSV file event: %v\n", err)
				continue
			}

			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()

			err = producer.PublishMessage(ctx, cfg.KafkaConfig.CSVTopic, csvFile.ID.String(), eventJSON)
			fmt.Printf("Published CSV file event to Kafka: %s\n", csvFile.ID)
			if err != nil {
				fmt.Printf("Error publishing to Kafka: %v\n", err)
				continue
			}

		}
	}

	// Log summary
	fmt.Printf("Total CSV files: %d, Total estimated rows: %d\n", csvCount, totalRowCount)
}
