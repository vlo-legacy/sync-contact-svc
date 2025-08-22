package kafka

import (
	"context"
	"encoding/json"
	"fmt"
	"path/filepath"
	"strings"
	"time"

	"sync-contact-svc/internal/csv"
	"sync-contact-svc/internal/models"

	"github.com/segmentio/kafka-go"
	"go.uber.org/zap"
)

type Producer struct {
	contactWriter *kafka.Writer
	fraudWriter   *kafka.Writer
	logger        *zap.SugaredLogger
	contactTopic  string
	fraudTopic    string
	brokers       []string
}

type ProducerConfig struct {
	Brokers      string
	ContactTopic string
	FraudTopic   string
}

func NewProducer(logger *zap.SugaredLogger, config ProducerConfig) *Producer {
	contactWriter := &kafka.Writer{
		Addr:         kafka.TCP(strings.Split(config.Brokers, ",")...),
		Topic:        config.ContactTopic,
		RequiredAcks: kafka.RequireAll,
		Balancer:     &kafka.LeastBytes{},
		WriteTimeout: 10 * time.Second,
		ReadTimeout:  10 * time.Second,
	}

	fraudWriter := &kafka.Writer{
		Addr:         kafka.TCP(strings.Split(config.Brokers, ",")...),
		Topic:        config.FraudTopic,
		RequiredAcks: kafka.RequireAll,
		Balancer:     &kafka.LeastBytes{},
		WriteTimeout: 10 * time.Second,
		ReadTimeout:  10 * time.Second,
	}

	return &Producer{
		contactWriter: contactWriter,
		fraudWriter:   fraudWriter,
		logger:        logger,
		contactTopic:  config.ContactTopic,
		fraudTopic:    config.FraudTopic,
		brokers:       strings.Split(config.Brokers, ","),
	}
}

func (p *Producer) Close() error {
	var contactErr, fraudErr error

	if p.contactWriter != nil {
		contactErr = p.contactWriter.Close()
	}

	if p.fraudWriter != nil {
		fraudErr = p.fraudWriter.Close()
	}

	if contactErr != nil {
		return contactErr
	}
	return fraudErr
}

// PublishContacts sends contact data to Kafka topic
func (p *Producer) PublishContacts(ctx context.Context, contacts []models.ContactData, sourceFile string) error {
	if len(contacts) == 0 {
		return nil
	}

	var messages []kafka.Message
	sourceFileName := filepath.Base(sourceFile)

	for _, contact := range contacts {
		event := models.ContactEvent{
			Operation: "create",
			Data:      contact,
			Source:    sourceFileName,
			Timestamp: time.Now(),
		}

		eventData, err := json.Marshal(event)
		if err != nil {
			p.logger.Errorw("failed to marshal contact event", "contact_id", contact.ID, "error", err)
			continue
		}

		message := kafka.Message{
			Key:   []byte(contact.ID),
			Value: eventData,
			Headers: []kafka.Header{
				{Key: "source", Value: []byte(sourceFileName)},
				{Key: "operation", Value: []byte("create")},
				{Key: "timestamp", Value: []byte(event.Timestamp.Format(time.RFC3339))},
			},
		}

		messages = append(messages, message)
	}

	if len(messages) == 0 {
		return fmt.Errorf("no valid messages to publish")
	}

	// Write messages to Kafka
	if err := p.contactWriter.WriteMessages(ctx, messages...); err != nil {
		return fmt.Errorf("failed to write contact messages to Kafka: %w", err)
	}

	p.logger.Infow("published contacts to Kafka",
		"topic", p.contactTopic,
		"source", sourceFileName,
		"count", len(messages),
	)

	return nil
}

// PublishSingleContact sends a single contact to Kafka
func (p *Producer) PublishSingleContact(ctx context.Context, contact models.ContactData, operation, sourceFile string) error {
	event := models.ContactEvent{
		Operation: operation,
		Data:      contact,
		Source:    filepath.Base(sourceFile),
		Timestamp: time.Now(),
	}

	eventData, err := json.Marshal(event)
	if err != nil {
		return fmt.Errorf("failed to marshal contact event: %w", err)
	}

	message := kafka.Message{
		Key:   []byte(contact.ID),
		Value: eventData,
		Headers: []kafka.Header{
			{Key: "source", Value: []byte(filepath.Base(sourceFile))},
			{Key: "operation", Value: []byte(operation)},
			{Key: "timestamp", Value: []byte(event.Timestamp.Format(time.RFC3339))},
		},
	}

	if err := p.contactWriter.WriteMessages(ctx, message); err != nil {
		return fmt.Errorf("failed to write contact message to Kafka: %w", err)
	}

	p.logger.Infow("published contact to Kafka",
		"topic", p.contactTopic,
		"contact_id", contact.ID,
		"operation", operation,
		"source", filepath.Base(sourceFile),
	)

	return nil
}

// PublishCSVData publishes parsed CSV data to appropriate Kafka topics
func (p *Producer) PublishCSVData(ctx context.Context, result *csv.ParseResult, sourceFile string) error {
	var publishErrors []error

	// Publish contacts if any
	if len(result.Contacts) > 0 {
		if err := p.PublishContacts(ctx, result.Contacts, sourceFile); err != nil {
			publishErrors = append(publishErrors, fmt.Errorf("contact publishing failed: %w", err))
		}
	}

	// Publish fraud data if any
	if len(result.FraudData) > 0 {
		if err := p.PublishFraudData(ctx, result.FraudData, sourceFile); err != nil {
			publishErrors = append(publishErrors, fmt.Errorf("fraud data publishing failed: %w", err))
		}
	}

	if len(publishErrors) > 0 {
		return fmt.Errorf("publishing errors: %v", publishErrors)
	}

	return nil
}

// PublishFraudData sends fraud data to Kafka topic
func (p *Producer) PublishFraudData(ctx context.Context, fraudData []models.FraudData, sourceFile string) error {
	if len(fraudData) == 0 {
		return nil
	}

	var messages []kafka.Message
	sourceFileName := filepath.Base(sourceFile)

	for _, fraud := range fraudData {
		event := models.FraudEvent{
			Operation: "create",
			Data:      fraud,
			Source:    sourceFileName,
			Timestamp: time.Now(),
		}

		eventData, err := json.Marshal(event)
		if err != nil {
			p.logger.Errorw("failed to marshal fraud event", "fraud_id", fraud.ID, "error", err)
			continue
		}

		message := kafka.Message{
			Key:   []byte(fraud.ID),
			Value: eventData,
			Headers: []kafka.Header{
				{Key: "source", Value: []byte(sourceFileName)},
				{Key: "operation", Value: []byte("create")},
				{Key: "type", Value: []byte(fraud.Type)},
				{Key: "risk_level", Value: []byte(fmt.Sprintf("%d", fraud.RiskLevel))},
				{Key: "timestamp", Value: []byte(event.Timestamp.Format(time.RFC3339))},
			},
		}

		messages = append(messages, message)
	}

	if len(messages) == 0 {
		return fmt.Errorf("no valid fraud messages to publish")
	}

	// Write messages to Kafka
	if err := p.fraudWriter.WriteMessages(ctx, messages...); err != nil {
		return fmt.Errorf("failed to write fraud messages to Kafka: %w", err)
	}

	p.logger.Infow("published fraud data to Kafka",
		"topic", p.fraudTopic,
		"source", sourceFileName,
		"count", len(messages),
	)

	return nil
}

// PublishSingleFraudData sends a single fraud record to Kafka
func (p *Producer) PublishSingleFraudData(ctx context.Context, fraud models.FraudData, operation, sourceFile string) error {
	event := models.FraudEvent{
		Operation: operation,
		Data:      fraud,
		Source:    filepath.Base(sourceFile),
		Timestamp: time.Now(),
	}

	eventData, err := json.Marshal(event)
	if err != nil {
		return fmt.Errorf("failed to marshal fraud event: %w", err)
	}

	message := kafka.Message{
		Key:   []byte(fraud.ID),
		Value: eventData,
		Headers: []kafka.Header{
			{Key: "source", Value: []byte(filepath.Base(sourceFile))},
			{Key: "operation", Value: []byte(operation)},
			{Key: "type", Value: []byte(fraud.Type)},
			{Key: "risk_level", Value: []byte(fmt.Sprintf("%d", fraud.RiskLevel))},
			{Key: "timestamp", Value: []byte(event.Timestamp.Format(time.RFC3339))},
		},
	}

	if err := p.fraudWriter.WriteMessages(ctx, message); err != nil {
		return fmt.Errorf("failed to write fraud message to Kafka: %w", err)
	}

	p.logger.Infow("published fraud data to Kafka",
		"topic", p.fraudTopic,
		"fraud_id", fraud.ID,
		"operation", operation,
		"type", fraud.Type,
		"risk_level", fraud.RiskLevel,
		"source", filepath.Base(sourceFile),
	)

	return nil
}

// PublishMessage publishes a message to a specified topic
func (p *Producer) PublishMessage(ctx context.Context, topic, key string, value []byte) error {
	// Create a new writer for the specified topic
	writer := &kafka.Writer{
		Addr:         kafka.TCP(p.brokers...),
		Topic:        topic,
		RequiredAcks: kafka.RequireAll,
		Balancer:     &kafka.LeastBytes{},
		WriteTimeout: 10 * time.Second,
		ReadTimeout:  10 * time.Second,
	}
	defer writer.Close()

	message := kafka.Message{
		Key:   []byte(key),
		Value: value,
	}

	return writer.WriteMessages(ctx, message)
}
