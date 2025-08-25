package csv

import (
	"encoding/csv"
	"fmt"
	"io"
	"os"
	"reflect"
	"strconv"
	"strings"
	"time"

	"sync-contact-svc/internal/models"

	"github.com/google/uuid"

	"go.uber.org/zap"
)

type Parser struct {
	logger *zap.SugaredLogger
}

type ParseResult struct {
	Contacts  []models.ContactData
	FraudData []models.FraudData
	DataType  string
}

// CSVRowCounter counts rows with phone numbers in CSV files
type CSVRowCounter struct{}

// NewCSVRowCounter creates a new CSVRowCounter instance
func NewCSVRowCounter() *CSVRowCounter {
	return &CSVRowCounter{}
}

func NewParser(logger *zap.SugaredLogger) *Parser {
	return &Parser{
		logger: logger,
	}
}

// ParseCSVFile reads and parses a CSV file into appropriate data structures
func (p *Parser) ParseCSVFile(filePath string) (*ParseResult, error) {
	file, err := os.Open(filePath)
	if err != nil {
		return nil, fmt.Errorf("failed to open CSV file: %w", err)
	}
	defer file.Close()

	reader := csv.NewReader(file)
	reader.TrimLeadingSpace = true

	// Read header row
	headers, err := reader.Read()
	if err != nil {
		return nil, fmt.Errorf("failed to read CSV headers: %w", err)
	}

	// Create header map for field mapping
	headerMap := make(map[string]int)
	for i, header := range headers {
		headerMap[strings.ToLower(strings.TrimSpace(header))] = i
	}

	// Determine data type based on filename and headers
	dataType := p.determineDataType(filePath, headers)

	result := &ParseResult{
		DataType: dataType,
	}

	lineNum := 1 // Start at 1 since we already read header

	for {
		record, err := reader.Read()
		if err == io.EOF {
			break
		}
		if err != nil {
			p.logger.Warnw("failed to read CSV line", "line", lineNum+1, "error", err)
			lineNum++
			continue
		}

		switch dataType {
		case "fraud":
			fraudData, err := p.mapRecordToFraud(record, headerMap)
			if err != nil {
				p.logger.Warnw("failed to map fraud record", "line", lineNum+1, "error", err)
			} else {
				result.FraudData = append(result.FraudData, fraudData)
			}
		case "contact":
		default:
			contact, err := p.mapRecordToContact(record, headerMap)
			if err != nil {
				p.logger.Warnw("failed to map contact record", "line", lineNum+1, "error", err)
			} else {
				result.Contacts = append(result.Contacts, contact)
			}
		}

		lineNum++
	}

	totalRecords := len(result.Contacts) + len(result.FraudData)
	p.logger.Infow("parsed CSV file",
		"file", filePath,
		"data_type", dataType,
		"contacts", len(result.Contacts),
		"fraud_records", len(result.FraudData),
		"total_records", totalRecords,
		"total_lines", lineNum)

	return result, nil
}

// mapRecordToContact maps a CSV record to ContactData struct
func (p *Parser) mapRecordToContact(record []string, headerMap map[string]int) (models.ContactData, error) {
	contact := models.ContactData{
		CreatedAt:   time.Now(),
		ProcessedAt: time.Now(),
	}

	// Use reflection to map CSV fields to struct fields
	contactValue := reflect.ValueOf(&contact).Elem()
	contactType := contactValue.Type()

	for i := 0; i < contactValue.NumField(); i++ {
		field := contactValue.Field(i)
		fieldType := contactType.Field(i)

		// Skip unexported fields and time fields (handled separately)
		if !field.CanSet() || fieldType.Type == reflect.TypeOf(time.Time{}) {
			continue
		}

		// Get CSV tag
		csvTag := fieldType.Tag.Get("csv")
		if csvTag == "" {
			continue
		}

		// Find column index
		colIndex, exists := headerMap[strings.ToLower(csvTag)]
		if !exists || colIndex >= len(record) {
			continue
		}

		// Set field value
		value := strings.TrimSpace(record[colIndex])
		if field.Kind() == reflect.String {
			field.SetString(value)
		}
	}

	// Generate ID if not provided
	if contact.ID == "" {
		contact.ID = p.generateContactID(contact)
	}

	return contact, nil
}

// generateContactID creates a unique UUID for contact if not provided
func (p *Parser) generateContactID(contact models.ContactData) string {
	return uuid.New().String()
}

// determineDataType determines the type of data based on filename and headers
func (p *Parser) determineDataType(filePath string, headers []string) string {
	// filename := strings.ToLower(filepath.Base(filePath))

	// // Check filename patterns first
	// if strings.Contains(filename, consts.FRAUD_FILE_PATTERN) ||
	// 	strings.Contains(filename, consts.SPAM_FILE_PATTERN) ||
	// 	strings.Contains(filename, consts.BLACKLIST_FILE_PATTERN) {
	// 	return "fraud"
	// }

	// // Check headers for fraud-specific fields
	// headerStr := strings.ToLower(strings.Join(headers, ","))
	// if strings.Contains(headerStr, "phone_number") &&
	// 	strings.Contains(headerStr, "risk_level") &&
	// 	strings.Contains(headerStr, "type") {
	// 	return "fraud"
	// }

	// Default to contact data
	return "fraud"
}

// mapRecordToFraud maps a CSV record to FraudData struct
func (p *Parser) mapRecordToFraud(record []string, headerMap map[string]int) (models.FraudData, error) {
	fraud := models.FraudData{
		CreatedAt:   time.Now(),
		ProcessedAt: time.Now(),
	}

	// Map basic string fields
	stringFields := map[string]*string{
		"phone_number": &fraud.PhoneNumber,
		"full_name":    &fraud.FullName,
		"type":         &fraud.Type,
		"category":     &fraud.Category,
		"source":       &fraud.Source,
	}

	for csvField, structField := range stringFields {
		if colIndex, exists := headerMap[csvField]; exists && colIndex < len(record) {
			*structField = strings.TrimSpace(record[colIndex])
		}
	}

	// Map risk_level (integer field)
	if colIndex, exists := headerMap["risk_level"]; exists && colIndex < len(record) {
		if riskStr := strings.TrimSpace(record[colIndex]); riskStr != "" {
			if risk, err := strconv.Atoi(riskStr); err == nil {
				fraud.RiskLevel = risk
			}
		}
	}

	// Generate ID if not provided
	if fraud.ID == "" {
		fraud.ID = p.generateFraudID(fraud)
	}

	// Validate required fields
	if fraud.PhoneNumber == "" {
		return fraud, fmt.Errorf("phone_number is required")
	}

	return fraud, nil
}

// generateFraudID creates a unique UUID for fraud record
func (p *Parser) generateFraudID(fraud models.FraudData) string {
	return uuid.New().String()
}

// CountPhoneNumbers counts the number of rows with valid phone numbers in a CSV file
func (c *CSVRowCounter) CountPhoneNumbers(reader io.Reader) (int, error) {
	csvReader := csv.NewReader(reader)
	csvReader.TrimLeadingSpace = true

	// Read header row to determine phone number column
	headers, err := csvReader.Read()
	if err != nil {
		return 0, fmt.Errorf("failed to read CSV headers: %w", err)
	}

	// Find phone number column index
	phoneColIndex := -1
	for i, header := range headers {
		headerLower := strings.ToLower(strings.TrimSpace(header))
		if headerLower == "phone_number" || headerLower == "phone" || headerLower == "phonenumber" {
			phoneColIndex = i
			break
		}
	}

	if phoneColIndex == -1 {
		return 0, fmt.Errorf("no phone number column found in CSV headers")
	}

	count := 0
	for {
		record, err := csvReader.Read()
		if err == io.EOF {
			break
		}
		if err != nil {
			// Skip invalid rows but continue counting
			continue
		}

		// Check if phone number column has a valid value
		if phoneColIndex < len(record) {
			phoneNumber := strings.TrimSpace(record[phoneColIndex])
			if c.isValidPhoneNumber(phoneNumber) {
				count++
			}
		}
	}

	return count, nil
}

// isValidPhoneNumber checks if a phone number string is valid (non-empty and contains digits)
func (c *CSVRowCounter) isValidPhoneNumber(phoneNumber string) bool {
	if phoneNumber == "" {
		return false
	}

	// Check if the string contains at least some digits
	hasDigit := false
	for _, char := range phoneNumber {
		if char >= '0' && char <= '9' {
			hasDigit = true
			break
		}
	}

	return hasDigit
}
