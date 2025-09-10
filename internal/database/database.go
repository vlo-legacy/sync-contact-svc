package database

import (
	"database/sql"
	"fmt"
	"log"
	"time"

	"sync-contact-svc/internal/env"
	"sync-contact-svc/internal/models"

	"github.com/google/uuid"
	_ "github.com/jackc/pgx/v5/stdlib"
)

var db *sql.DB

// Init initializes the database connection
func Init() error {
	host := env.GetString("DB_HOST", "localhost")
	port := env.GetInt("DB_PORT", 5432)
	user := env.GetString("DB_USER", "postgres")
	password := env.GetString("DB_PASSWORD", "")
	dbname := env.GetString("DB_NAME", "sync_contact_svc")
	sslmode := env.GetString("DB_SSLMODE", "disable")

	psqlInfo := fmt.Sprintf("host=%s port=%d user=%s password=%s dbname=%s sslmode=%s",
		host, port, user, password, dbname, sslmode)

	var err error
	db, err = sql.Open("pgx", psqlInfo)
	if err != nil {
		return fmt.Errorf("failed to open database: %w", err)
	}

	// Test the connection
	if err = db.Ping(); err != nil {
		return fmt.Errorf("failed to ping database: %w", err)
	}

	log.Println("Database connection established")
	return nil
}

// Close closes the database connection
func Close() error {
	if db != nil {
		return db.Close()
	}
	return nil
}

// GetLastSyncCheckStatus retrieves the most recent sync check status record
func GetLastSyncCheckStatus() (*models.SyncCheckStatus, error) {
	if db == nil {
		return nil, fmt.Errorf("database not initialized")
	}

	query := `
		SELECT id, checked_at, last_spam_data_at, processed_at, has_new_spam_data, new_spam_data_count
		FROM sync_check_status
		ORDER BY checked_at DESC
		LIMIT 1
	`

	var status models.SyncCheckStatus
	err := db.QueryRow(query).Scan(
		&status.ID,
		&status.CheckedAt,
		&status.LastSpamDataAt,
		&status.ProcessedAt,
		&status.HasNewSpamData,
		&status.NewSpamDataCount,
	)

	if err != nil {
		if err == sql.ErrNoRows {
			// Return default values if no record exists
			return &models.SyncCheckStatus{
				ID:               uuid.New(),
				CheckedAt:        time.Time{}.Add(-365 * 24 * time.Hour),
				LastSpamDataAt:   time.Time{}.Add(-365 * 24 * time.Hour),
				ProcessedAt:      time.Time{}.Add(-365 * 24 * time.Hour),
				HasNewSpamData:   false,
				NewSpamDataCount: 0,
			}, nil
		}
		return nil, fmt.Errorf("failed to query last sync check status: %w", err)
	}

	return &status, nil
}

// GetLastTimeCheck retrieves just the last checked time
func GetLastTimeCheck() time.Time {
	status, err := GetLastSyncCheckStatus()
	if err != nil {
		log.Printf("Error getting last sync check status: %v", err)
		return time.Time{} // Return zero time on error
	}
	return status.CheckedAt
}

// InsertOrUpdateSyncCheckStatus inserts a new sync check status record
func InsertOrUpdateSyncCheckStatus(hasNewSpamData bool, newSpamDataCount int) error {
	if db == nil {
		return fmt.Errorf("database not initialized")
	}

	// Generate UUID in Go code
	statusID := uuid.New()
	now := time.Now()
	var lastSpamDataAt *time.Time

	if hasNewSpamData {
		lastSpamDataAt = &now
	}

	query := `
		INSERT INTO sync_check_status (id, checked_at, last_spam_data_at, processed_at, has_new_spam_data, new_spam_data_count, created_at, updated_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
	`

	_, err := db.Exec(query, statusID, now, lastSpamDataAt, now, hasNewSpamData, newSpamDataCount, now, now)
	if err != nil {
		return fmt.Errorf("failed to insert sync check status: %w", err)
	}

	return nil
}

// InsertSyncCSVFile inserts a new CSV file record
func InsertSyncCSVFile(syncCheckID uuid.UUID, name, downloadURL string, lastModified time.Time) (*models.SyncCSVFile, error) {
	query := `
		INSERT INTO sync_csv_files (id, sync_check_id, name, last_modified, download_url, process_status, created_at, updated_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
		RETURNING id, sync_check_id, name, last_modified, download_url, process_status, row_count, created_at, updated_at
	`

	id := uuid.New()
	now := time.Now()
	processStatus := models.ProcessStatusWaiting

	var csvFile models.SyncCSVFile
	err := db.QueryRow(query, id, syncCheckID, name, lastModified, downloadURL, processStatus, now, now).Scan(
		&csvFile.ID, &csvFile.SyncCheckID, &csvFile.Name, &csvFile.LastModified,
		&csvFile.DownloadURL, &csvFile.ProcessStatus, &csvFile.RowCount, &csvFile.CreatedAt, &csvFile.UpdatedAt,
	)

	if err != nil {
		return nil, fmt.Errorf("failed to insert CSV file: %w", err)
	}

	return &csvFile, nil
}

// GetSyncCSVFilesByStatus retrieves CSV files by their process status
func GetSyncCSVFilesByStatus(status string) ([]models.SyncCSVFile, error) {
	query := `
		SELECT id, sync_check_id, name, last_modified, download_url, process_status, row_count, created_at, updated_at
		FROM sync_csv_files
		WHERE process_status = $1
		ORDER BY created_at ASC
	`

	rows, err := db.Query(query, status)
	if err != nil {
		return nil, fmt.Errorf("failed to query CSV files by status: %w", err)
	}
	defer rows.Close()

	var csvFiles []models.SyncCSVFile
	for rows.Next() {
		var csvFile models.SyncCSVFile
		err := rows.Scan(
			&csvFile.ID, &csvFile.SyncCheckID, &csvFile.Name, &csvFile.LastModified,
			&csvFile.DownloadURL, &csvFile.ProcessStatus, &csvFile.RowCount, &csvFile.CreatedAt, &csvFile.UpdatedAt,
		)
		if err != nil {
			return nil, fmt.Errorf("failed to scan CSV file: %w", err)
		}
		csvFiles = append(csvFiles, csvFile)
	}

	if err = rows.Err(); err != nil {
		return nil, fmt.Errorf("error iterating over CSV files: %w", err)
	}

	return csvFiles, nil
}

// UpdateSyncCSVFileStatus updates the process status of a CSV file
func UpdateSyncCSVFileStatus(id uuid.UUID, status string) error {
	query := `
		UPDATE sync_csv_files
		SET process_status = $2, updated_at = $3
		WHERE id = $1
	`

	result, err := db.Exec(query, id, status, time.Now())
	if err != nil {
		return fmt.Errorf("failed to update CSV file status: %w", err)
	}

	rowsAffected, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("failed to get rows affected: %w", err)
	}

	if rowsAffected == 0 {
		return fmt.Errorf("no CSV file found with ID: %s", id)
	}

	return nil
}

// UpdateSyncCSVFileRowCount updates the row count of a CSV file
func UpdateSyncCSVFileRowCount(id uuid.UUID, rowCount int) error {
	query := `
		UPDATE sync_csv_files
		SET row_count = $2, updated_at = $3
		WHERE id = $1
	`

	result, err := db.Exec(query, id, rowCount, time.Now())
	if err != nil {
		return fmt.Errorf("failed to update CSV file row count: %w", err)
	}

	rowsAffected, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("failed to get rows affected: %w", err)
	}

	if rowsAffected == 0 {
		return fmt.Errorf("no CSV file found with ID: %s", id)
	}

	return nil
}
