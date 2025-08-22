package models

import (
	"time"

	"github.com/google/uuid"
)

// SyncCheckStatus represents a record from the sync_check_status table
type SyncCheckStatus struct {
	ID               uuid.UUID `json:"id" db:"id"`
	CheckedAt        time.Time `json:"checked_at" db:"checked_at"`                   // Time when check function was called
	LastSpamDataAt   time.Time `json:"last_spam_data_at" db:"last_spam_data_at"`     // Time when spam data was last found (zero time if HasNewSpamData is false)
	ProcessedAt      time.Time `json:"processed_at" db:"processed_at"`               // Time when data was last processed
	HasNewSpamData   bool      `json:"has_new_spam_data" db:"has_new_spam_data"`     // Whether new spam data was found
	NewSpamDataCount int       `json:"new_spam_data_count" db:"new_spam_data_count"` // Count of new spam data records
}
