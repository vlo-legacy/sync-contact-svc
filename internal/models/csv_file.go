package models

import (
	"time"

	"github.com/google/uuid"
)

// ProcessStatus constants for CSV file processing
const (
	ProcessStatusWaiting    = "waiting"
	ProcessStatusProcessing = "processing"
	ProcessStatusProcessed  = "processed"
	ProcessStatusError      = "error"
)

// SyncCSVFile represents a CSV file from the VLO API
type SyncCSVFile struct {
	ID            uuid.UUID `json:"id" db:"id"`
	SyncCheckID   uuid.UUID `json:"sync_check_id" db:"sync_check_id"`
	Name          string    `json:"name" db:"name"`
	LastModified  time.Time `json:"last_modified" db:"last_modified"`
	DownloadURL   string    `json:"download_url" db:"download_url"`
	ProcessStatus string    `json:"process_status" db:"process_status"`
	RowCount      int       `json:"row_count" db:"row_count"`
	CreatedAt     time.Time `json:"created_at" db:"created_at"`
	UpdatedAt     time.Time `json:"updated_at" db:"updated_at"`
}

// CSVFileEvent represents a Kafka event for CSV file operations
type CSVFileEvent struct {
	Operation string      `json:"operation"`
	Data      SyncCSVFile `json:"data"`
	Source    string      `json:"source"`
	Timestamp time.Time   `json:"timestamp"`
}
