package models

import "time"

// ContactData represents a contact record from CSV
type ContactData struct {
	ID          string    `json:"id" csv:"id"`
	FirstName   string    `json:"first_name" csv:"first_name"`
	LastName    string    `json:"last_name" csv:"last_name"`
	Email       string    `json:"email" csv:"email"`
	Phone       string    `json:"phone" csv:"phone"`
	Company     string    `json:"company" csv:"company"`
	Department  string    `json:"department" csv:"department"`
	JobTitle    string    `json:"job_title" csv:"job_title"`
	Address     string    `json:"address" csv:"address"`
	City        string    `json:"city" csv:"city"`
	State       string    `json:"state" csv:"state"`
	Country     string    `json:"country" csv:"country"`
	PostalCode  string    `json:"postal_code" csv:"postal_code"`
	Notes       string    `json:"notes" csv:"notes"`
	CreatedAt   time.Time `json:"created_at"`
	ProcessedAt time.Time `json:"processed_at"`
}

// ContactEvent represents the Kafka message payload
type ContactEvent struct {
	Operation string      `json:"operation"` // "create", "update", "delete"
	Data      ContactData `json:"data"`
	Source    string      `json:"source"` // CSV filename
	Timestamp time.Time   `json:"timestamp"`
}

