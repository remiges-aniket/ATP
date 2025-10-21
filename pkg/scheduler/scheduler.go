// pkg/scheduler/scheduler.go
package scheduler

import (
	"context"
	"time"

	"github.com/sirupsen/logrus"
)

// Scheduler triggers periodic tasks at a configured interval.
type Scheduler struct {
	Interval      time.Duration
	Logger        *logrus.Logger
	DataIngestion func(ctx context.Context) error
	PortfolioEval func(ctx context.Context) error
	StrategyEval  func(ctx context.Context) error
}

// New creates a new Scheduler with the given interval and logger.
func New(interval time.Duration, logger *logrus.Logger) *Scheduler {
	return &Scheduler{Interval: interval, Logger: logger}
}

// Start runs the scheduler, triggering tasks until the context is canceled.
func (s *Scheduler) Start(ctx context.Context) {
	ticker := time.NewTicker(s.Interval)
	defer ticker.Stop()

	s.Logger.Infof("Scheduler started: interval %v", s.Interval)

	for {
		select {
		case <-ctx.Done():
			s.Logger.Info("Scheduler stopped")
			return
		case <-ticker.C:
			s.runOnce(ctx)
		}
	}
}

// runOnce executes the configured tasks once.
func (s *Scheduler) runOnce(ctx context.Context) {
	s.Logger.Infof("Scheduler trigger at %v", time.Now())

	if err := s.DataIngestion(ctx); err != nil {
		s.Logger.Errorf("Data ingestion error: %v", err)
	}

	if err := s.PortfolioEval(ctx); err != nil {
		s.Logger.Errorf("Portfolio evaluation error: %v", err)
	}

	if err := s.StrategyEval(ctx); err != nil {
		s.Logger.Errorf("Strategy evaluation error: %v", err)
	}
}
