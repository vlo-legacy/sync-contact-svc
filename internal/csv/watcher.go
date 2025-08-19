package csv

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/fsnotify/fsnotify"
	"gitlab.osdev.cloud/f19/vlo/be/sync-contact-svc/internal/consts"
	"go.uber.org/zap"
)

type FileHandler func(*ParseResult, string) error

type Watcher struct {
	logger      *zap.SugaredLogger
	parser      *Parser
	watchDir    string
	backupDir   string
	fileHandler FileHandler
	fsWatcher   *fsnotify.Watcher
}

type WatcherConfig struct {
	WatchDirectory  string
	BackupDirectory string
	PollInterval    time.Duration
	FileHandler     FileHandler
}

func NewWatcher(logger *zap.SugaredLogger, config WatcherConfig) (*Watcher, error) {
	parser := NewParser(logger)

	fsWatcher, err := fsnotify.NewWatcher()
	if err != nil {
		return nil, fmt.Errorf("failed to create file watcher: %w", err)
	}

	return &Watcher{
		logger:      logger,
		parser:      parser,
		watchDir:    config.WatchDirectory,
		backupDir:   config.BackupDirectory,
		fileHandler: config.FileHandler,
		fsWatcher:   fsWatcher,
	}, nil
}

func (w *Watcher) Start(ctx context.Context) error {
	// Ensure watch directory exists
	if err := os.MkdirAll(w.watchDir, 0755); err != nil {
		return fmt.Errorf("failed to create watch directory: %w", err)
	}

	// Ensure backup directory exists
	if err := os.MkdirAll(w.backupDir, 0755); err != nil {
		return fmt.Errorf("failed to create backup directory: %w", err)
	}

	// Add directory to watcher
	if err := w.fsWatcher.Add(w.watchDir); err != nil {
		return fmt.Errorf("failed to add directory to watcher: %w", err)
	}

	w.logger.Infow("CSV watcher started", "directory", w.watchDir)

	// Process existing files first
	if err := w.processExistingFiles(); err != nil {
		w.logger.Errorw("failed to process existing files", "error", err)
	}

	// Start watching for new files
	go w.watchLoop(ctx)

	return nil
}

func (w *Watcher) Stop() error {
	if w.fsWatcher != nil {
		return w.fsWatcher.Close()
	}
	return nil
}

func (w *Watcher) watchLoop(ctx context.Context) {
	defer w.fsWatcher.Close()

	for {
		select {
		case <-ctx.Done():
			w.logger.Info("CSV watcher stopped")
			return
		case event, ok := <-w.fsWatcher.Events:
			if !ok {
				return
			}
			w.handleFileEvent(event)
		case err, ok := <-w.fsWatcher.Errors:
			if !ok {
				return
			}
			w.logger.Errorw("file watcher error", "error", err)
		}
	}
}

func (w *Watcher) handleFileEvent(event fsnotify.Event) {
	// Only process CSV files
	if !w.isCSVFile(event.Name) {
		return
	}

	// Only process write/create events
	if event.Op&fsnotify.Write == fsnotify.Write || event.Op&fsnotify.Create == fsnotify.Create {
		// Add small delay to ensure file write is complete
		time.Sleep(100 * time.Millisecond)

		w.logger.Infow("detected CSV file", "file", event.Name, "operation", event.Op.String())
		w.processFile(event.Name)
	}
}

func (w *Watcher) processExistingFiles() error {
	files, err := filepath.Glob(filepath.Join(w.watchDir, "*.csv"))
	if err != nil {
		return fmt.Errorf("failed to glob CSV files: %w", err)
	}

	for _, file := range files {
		// Skip already processed files
		if w.isProcessedFile(file) {
			// If file is already processed but still in the watch directory, move it to backup
			if err := w.moveFileToBackup(file); err != nil {
				w.logger.Errorw("failed to move already processed file to backup", "file", file, "error", err)
			}
			continue
		}

		w.logger.Infow("processing existing CSV file", "file", file)
		w.processFile(file)
	}

	return nil
}

func (w *Watcher) processFile(filePath string) {
	// Skip if file is already processed or has error suffix
	if w.isProcessedFile(filePath) {
		return
	}

	// Parse CSV file
	result, err := w.parser.ParseCSVFile(filePath)
	if err != nil {
		w.logger.Errorw("failed to parse CSV file", "file", filePath, "error", err)
		w.markFileAsError(filePath, err)
		return
	}

	totalRecords := len(result.Contacts) + len(result.FraudData)
	if totalRecords == 0 {
		w.logger.Warnw("no valid records found in CSV file", "file", filePath)
		w.markFileAsProcessed(filePath)

		// Move empty file to backup as well
		if err := w.moveFileToBackup(filePath); err != nil {
			w.logger.Errorw("failed to move empty file to backup", "file", filePath, "error", err)
		}
		return
	}

	// Handle the parsed data
	if err := w.fileHandler(result, filePath); err != nil {
		w.logger.Errorw("failed to handle CSV data", "file", filePath, "error", err)
		w.markFileAsError(filePath, err)
		return
	}

	// Mark file as processed
	w.markFileAsProcessed(filePath)

	// Move file to backup directory
	if err := w.moveFileToBackup(filePath); err != nil {
		w.logger.Errorw("failed to move file to backup", "file", filePath, "error", err)
		// Don't return error here - file was processed successfully
	}

	w.logger.Infow("successfully processed CSV file",
		"file", filePath,
		"data_type", result.DataType,
		"contacts", len(result.Contacts),
		"fraud_records", len(result.FraudData),
		"total_records", totalRecords)
}

func (w *Watcher) isCSVFile(filePath string) bool {
	return strings.HasSuffix(strings.ToLower(filePath), ".csv") &&
		!strings.HasSuffix(filePath, consts.CSV_PROCESSED_SUFFIX) &&
		!strings.HasSuffix(filePath, consts.CSV_ERROR_SUFFIX)
}

func (w *Watcher) isProcessedFile(filePath string) bool {
	processedFile := filePath + consts.CSV_PROCESSED_SUFFIX
	errorFile := filePath + consts.CSV_ERROR_SUFFIX

	if _, err := os.Stat(processedFile); err == nil {
		return true
	}

	if _, err := os.Stat(errorFile); err == nil {
		return true
	}

	return false
}

func (w *Watcher) markFileAsProcessed(filePath string) {
	processedFile := filePath + consts.CSV_PROCESSED_SUFFIX
	if err := w.createMarkerFile(processedFile, "processed successfully"); err != nil {
		w.logger.Errorw("failed to create processed marker", "file", processedFile, "error", err)
	}
}

func (w *Watcher) markFileAsError(filePath string, processingErr error) {
	errorFile := filePath + consts.CSV_ERROR_SUFFIX
	errorMsg := fmt.Sprintf("processing error: %v", processingErr)
	if err := w.createMarkerFile(errorFile, errorMsg); err != nil {
		w.logger.Errorw("failed to create error marker", "file", errorFile, "error", err)
	}
}

func (w *Watcher) createMarkerFile(filePath, content string) error {
	file, err := os.Create(filePath)
	if err != nil {
		return err
	}
	defer file.Close()

	timestamp := time.Now().Format(time.RFC3339)
	_, err = file.WriteString(fmt.Sprintf("%s\n%s\n", timestamp, content))
	return err
}

func (w *Watcher) moveFileToBackup(filePath string) error {
	// Get the base filename
	filename := filepath.Base(filePath)

	// Create timestamp-based backup filename to avoid conflicts
	timestamp := time.Now().Format("20060102_150405")
	backupFileName := fmt.Sprintf("%s_%s", timestamp, filename)
	backupFilePath := filepath.Join(w.backupDir, backupFileName)

	// Move the original file
	if err := os.Rename(filePath, backupFilePath); err != nil {
		return fmt.Errorf("failed to move file to backup: %w", err)
	}

	// Also move the processed marker file if it exists
	processedMarkerFile := filePath + consts.CSV_PROCESSED_SUFFIX
	if _, err := os.Stat(processedMarkerFile); err == nil {
		backupMarkerFile := backupFilePath + consts.CSV_PROCESSED_SUFFIX
		if err := os.Rename(processedMarkerFile, backupMarkerFile); err != nil {
			w.logger.Warnw("failed to move processed marker to backup", "file", processedMarkerFile, "error", err)
		}
	}

	w.logger.Infow("moved file to backup", "original", filePath, "backup", backupFilePath)
	return nil
}
