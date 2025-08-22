package kafka

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"sync-contact-svc/internal/csv"
	"sync-contact-svc/internal/database"
	"sync-contact-svc/internal/models"

	"github.com/segmentio/kafka-go"
	"go.uber.org/zap"
)

type Consumer struct {
	reader *kafka.Reader
	logger *zap.SugaredLogger
	csvDir string
	config ConsumerConfig
}

type ConsumerConfig struct {
	Brokers      []string
	Topic        string
	GroupID      string
	CSVDirectory string
	// Add Kafka publishing configuration
	ContactTopic string
	FraudTopic   string
}

func NewConsumer(logger *zap.SugaredLogger, config ConsumerConfig) *Consumer {
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:  config.Brokers,
		Topic:    config.Topic,
		GroupID:  config.GroupID,
		MinBytes: 10e3, // 10KB
		MaxBytes: 10e6, // 10MB
	})

	return &Consumer{
		reader: reader,
		logger: logger,
		csvDir: config.CSVDirectory,
		config: config,
	}
}

func (c *Consumer) Close() error {
	return c.reader.Close()
}

// Start starts consuming messages
func (c *Consumer) Start(ctx context.Context) error {
	c.logger.Infow("Starting CSV file consumer", "topic", c.reader.Config().Topic)

	// Add heartbeat counter for periodic logging
	heartbeatCounter := 0

	for {
		select {
		case <-ctx.Done():
			c.logger.Info("Consumer context cancelled, stopping...")
			return ctx.Err()
		default:
			// Read message with shorter timeout to avoid blocking
			readCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
			message, err := c.reader.ReadMessage(readCtx)
			cancel()

			if err != nil {
				if err == context.DeadlineExceeded {
					// This is expected when no messages are available
					// Don't log this as an error, just continue
					heartbeatCounter++
					// Log heartbeat every 600 iterations (5 seconds * 600 = 50 minutes)
					if heartbeatCounter%600 == 0 {
						c.logger.Infow("Consumer heartbeat", "status", "waiting_for_messages", "topic", c.reader.Config().Topic)
					}
					continue
				}
				if err == context.Canceled {
					// Context was cancelled, exit gracefully
					c.logger.Info("Consumer context cancelled, stopping...")
					return ctx.Err()
				}
				// Check if this is a context-related error that's not worth logging
				if strings.Contains(err.Error(), "context") || strings.Contains(err.Error(), "timeout") {
					// Context/timeout errors are expected, just continue
					heartbeatCounter++
					if heartbeatCounter%600 == 0 {
						c.logger.Infow("Consumer heartbeat", "status", "waiting_for_messages", "topic", c.reader.Config().Topic)
					}
					continue
				}

				// Log only unexpected errors
				c.logger.Warnw("Unexpected error reading message", "error", err)
				// Add small delay to avoid tight loop on errors
				time.Sleep(1 * time.Second)
				continue
			}

			// Reset heartbeat counter when we get a message
			heartbeatCounter = 0

			// Process the message
			if err := c.processMessage(ctx, message); err != nil {
				c.logger.Errorw("Error processing message", "error", err, "offset", message.Offset)
			}
		}
	}
}

// processMessage processes a single Kafka message
func (c *Consumer) processMessage(ctx context.Context, message kafka.Message) error {
	c.logger.Infow("Processing message", "key", string(message.Key), "offset", message.Offset)

	var event models.CSVFileEvent
	if err := json.Unmarshal(message.Value, &event); err != nil {
		return fmt.Errorf("failed to unmarshal CSV file event: %w", err)
	}

	// Update status to processing
	if err := database.UpdateSyncCSVFileStatus(event.Data.ID, models.ProcessStatusProcessing); err != nil {
		return fmt.Errorf("failed to update CSV file status: %w", err)
	}

	// Download and process the CSV file
	if err := c.downloadAndProcessCSV(ctx, &event.Data); err != nil {
		// Update status to error
		if updateErr := database.UpdateSyncCSVFileStatus(event.Data.ID, models.ProcessStatusError); updateErr != nil {
			c.logger.Errorw("Failed to update CSV file status to error", "error", updateErr)
		}
		return fmt.Errorf("failed to download and process CSV: %w", err)
	}

	// Update status to processed
	if err := database.UpdateSyncCSVFileStatus(event.Data.ID, models.ProcessStatusProcessed); err != nil {
		return fmt.Errorf("failed to update CSV file status to processed: %w", err)
	}

	c.logger.Infow("Successfully processed CSV file", "file_id", event.Data.ID, "name", event.Data.Name)
	return nil
}

// downloadAndProcessCSV downloads and processes a CSV file
func (c *Consumer) downloadAndProcessCSV(ctx context.Context, csvFile *models.SyncCSVFile) error {
	c.logger.Infow("Downloading CSV file", "name", csvFile.Name, "url", csvFile.DownloadURL)

	// Create HTTP request
	req, err := http.NewRequestWithContext(ctx, "GET", csvFile.DownloadURL, nil)
	if err != nil {
		return fmt.Errorf("failed to create request: %w", err)
	}

	// Make HTTP request
	client := &http.Client{Timeout: 60 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		return fmt.Errorf("failed to download file: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("download failed with status: %d", resp.StatusCode)
	}

	// Create CSV directory if it doesn't exist
	if err := os.MkdirAll(c.csvDir, 0755); err != nil {
		return fmt.Errorf("failed to create CSV directory: %w", err)
	}

	// Create backup directory with date-based structure
	backupDir := filepath.Join(c.csvDir, "backup", time.Now().Format("2006-01-02"))
	if err := os.MkdirAll(backupDir, 0755); err != nil {
		return fmt.Errorf("failed to create backup directory: %w", err)
	}

	// Create file path in backup directory
	fileName := filepath.Base(csvFile.Name)
	if fileName == "" {
		fileName = fmt.Sprintf("csv_%s.csv", csvFile.ID.String())
	}
	backupFilePath := filepath.Join(backupDir, fileName)

	// Create file in backup directory
	file, err := os.Create(backupFilePath)
	if err != nil {
		return fmt.Errorf("failed to create file: %w", err)
	}
	defer file.Close()

	// Copy content to file
	_, err = io.Copy(file, resp.Body)
	if err != nil {
		return fmt.Errorf("failed to write file: %w", err)
	}

	c.logger.Infow("Successfully downloaded CSV file", "file_path", backupFilePath, "size", resp.ContentLength)

	// Count rows in the CSV file
	rowCount, err := c.countCSVRows(backupFilePath)
	if err != nil {
		c.logger.Warnw("Failed to count CSV rows", "error", err, "file_path", backupFilePath)
		// Continue processing even if row counting fails
		rowCount = 0
	} else {
		c.logger.Infow("CSV row count", "file_path", backupFilePath, "row_count", rowCount)

		// Update the row count in the database
		if err := database.UpdateSyncCSVFileRowCount(csvFile.ID, rowCount); err != nil {
			c.logger.Errorw("Failed to update CSV file row count", "error", err, "file_id", csvFile.ID)
		} else {
			c.logger.Infow("Updated CSV file row count", "file_id", csvFile.ID, "row_count", rowCount)
		}
	}

	// Parse the CSV file content and push to Kafka topics
	if err := c.parseAndPublishCSV(backupFilePath, csvFile); err != nil {
		c.logger.Errorw("Failed to parse and publish CSV", "error", err, "file_path", backupFilePath)
		// Don't return error here - file was downloaded and counted successfully
	}

	return nil
}

// countCSVRows counts the rows in a CSV file, specifically looking for phone numbers
func (c *Consumer) countCSVRows(filePath string) (int, error) {
	// Open the downloaded file
	file, err := os.Open(filePath)
	if err != nil {
		return 0, fmt.Errorf("failed to open file: %w", err)
	}
	defer file.Close()

	// Create CSV row counter
	counter := csv.NewCSVRowCounter()

	// Count rows with valid phone numbers
	rowCount, err := counter.CountPhoneNumbers(file)
	if err != nil {
		return 0, fmt.Errorf("failed to count CSV rows: %w", err)
	}

	return rowCount, nil
}

// parseAndPublishCSV parses the CSV file and publishes the data to appropriate Kafka topics
func (c *Consumer) parseAndPublishCSV(filePath string, csvFile *models.SyncCSVFile) error {
	c.logger.Infow("Parsing CSV file for Kafka publishing", "file_path", filePath)

	// Create CSV parser
	parser := csv.NewParser(c.logger)

	// Parse the CSV file
	result, err := parser.ParseCSVFile(filePath)
	if err != nil {
		return fmt.Errorf("failed to parse CSV file: %w", err)
	}

	c.logger.Infow("CSV parsing completed",
		"file_path", filePath,
		"data_type", result.DataType,
		"contacts", len(result.Contacts),
		"fraud_records", len(result.FraudData))

	// Create Kafka producer for publishing parsed data
	producerConfig := ProducerConfig{
		Brokers:      strings.Join(c.config.Brokers, ","), // Convert slice to comma-separated string
		ContactTopic: c.config.ContactTopic,
		FraudTopic:   c.config.FraudTopic,
	}
	producer := NewProducer(c.logger, producerConfig)
	defer producer.Close()

	// Publish contacts if any
	if len(result.Contacts) > 0 {
		c.logger.Infow("Publishing contacts to Kafka", "count", len(result.Contacts))
		if err := producer.PublishContacts(context.Background(), result.Contacts, filePath); err != nil {
			c.logger.Errorw("Failed to publish contacts to Kafka", "error", err, "file_path", filePath)
		} else {
			c.logger.Infow("Successfully published contacts to Kafka", "count", len(result.Contacts))
		}
	}

	// Publish fraud data if any
	if len(result.FraudData) > 0 {
		c.logger.Infow("Publishing fraud data to Kafka", "count", len(result.FraudData))
		if err := producer.PublishFraudData(context.Background(), result.FraudData, filePath); err != nil {
			c.logger.Errorw("Failed to publish fraud data to Kafka", "error", err, "file_path", filePath)
		} else {
			c.logger.Infow("Successfully published fraud data to Kafka", "count", len(result.FraudData))
		}
	}

	return nil
}
