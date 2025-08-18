package models

import "time"

// FraudData represents a fraud/spam phone record from CSV
type FraudData struct {
	ID          string    `json:"id"`
	PhoneNumber string    `json:"phone_number" csv:"phone_number"`
	FullName    string    `json:"full_name" csv:"full_name"`
	Type        string    `json:"type" csv:"type"`                 // fraud, spam, etc.
	Category    string    `json:"category" csv:"category"`         // Lừa đảo, Quảng cáo, etc.
	RiskLevel   int       `json:"risk_level" csv:"risk_level"`     // 1-5 risk score
	Source      string    `json:"source" csv:"source"`             // system_detected, user_reported, etc.
	CreatedAt   time.Time `json:"created_at"`
	ProcessedAt time.Time `json:"processed_at"`
}

// FraudEvent represents the Kafka message payload for fraud data
type FraudEvent struct {
	Operation string    `json:"operation"` // "create", "update", "delete"
	Data      FraudData `json:"data"`
	Source    string    `json:"source"` // CSV filename
	Timestamp time.Time `json:"timestamp"`
}

// GetRiskDescription returns a human-readable risk description
func (f *FraudData) GetRiskDescription() string {
	switch f.RiskLevel {
	case 5:
		return "Very High Risk"
	case 4:
		return "High Risk"
	case 3:
		return "Medium Risk"
	case 2:
		return "Low Risk"
	case 1:
		return "Very Low Risk"
	default:
		return "Unknown Risk"
	}
}

// IsHighRisk returns true if the record is high risk (level 4-5)
func (f *FraudData) IsHighRisk() bool {
	return f.RiskLevel >= 4
}

