package scheduler

import (
	"log"
	"os"
	"sync-contact-svc/internal/config"
	"sync-contact-svc/internal/kafka"
	"sync-contact-svc/internal/worker"
	"time"

	"github.com/robfig/cron/v3"
)

type Scheduler struct {
	cron     *cron.Cron
	producer *kafka.Producer
	config   *config.Config
}

func NewScheduler(producer *kafka.Producer, cfg *config.Config) *Scheduler {
	s := &Scheduler{
		cron:     cron.New(),
		producer: producer,
		config:   cfg,
	}

	// Get cron schedule from environment variable, default to every hour
	cronSchedule := getEnv("CRON_SCHEDULE", "@every 24h")

	startTime := time.Now()
	// Schedule CSV check with panic recovery
	_, err := s.cron.AddFunc(cronSchedule, func() {
		defer func() {
			if r := recover(); r != nil {
				log.Printf("[Scheduler] ❌ Job panicked: %v", r)
				log.Printf("[Scheduler] 🔄 Continuing to next scheduled run...")
			}
		}()

		log.Printf("[Scheduler] 🔍 Starting scheduled CSV check...")
		worker.DoCheckHasNewSpamData(s.producer, s.config)
		log.Printf("[Scheduler] ✅ CSV check completed")
	})

	if err != nil {
		log.Fatalf("Failed to schedule DoCheckHasNewSpamData: %v", err)
	} else {
		endTime := time.Now()
		log.Printf("DoCheckHasNewSpamData scheduled successfully.")
		nextRun := startTime.Add(1*time.Hour - endTime.Sub(startTime))
		log.Printf("Next scheduled run at: %v", nextRun)
	}

	log.Printf("Scheduler initialized with DoCheckHasNewSpamData (%s).", cronSchedule)

	// Start the scheduler
	s.cron.Start()
	log.Printf("Scheduler started")

	return s
}

func (s *Scheduler) Stop() {
	if s.cron != nil {
		s.cron.Stop()
		log.Printf("Scheduler stopped")
	}
}

// getEnv gets an environment variable or returns a default value
func getEnv(key, defaultValue string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return defaultValue
}
