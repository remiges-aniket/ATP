package main

import (
	"context"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/remiges-aniket/ATP/internal/auth"
	"github.com/remiges-aniket/ATP/internal/broker"
	"github.com/remiges-aniket/ATP/internal/portfolio"
	"github.com/remiges-aniket/ATP/pkg/config"
	"github.com/remiges-aniket/ATP/pkg/database"
	"github.com/remiges-aniket/ATP/pkg/logger"
	"github.com/remiges-aniket/ATP/pkg/redis"
	"github.com/remiges-aniket/ATP/pkg/scheduler"
	"github.com/remiges-aniket/ATP/pkg/telemetry"
)

func main() {
	// Load configuration
	cfg, err := config.Load()
	if err != nil {
		log.Fatalf("Failed to load config: %v", err)
	}

	// Initialize logger
	logger := logger.New(cfg.LogLevel, cfg.Env)
	logger.Info("Starting ATP API Server", "version", "1.0.0", "env", cfg.Env)

	// Initialize OpenTelemetry
	telemetryProvider, cleanup, err := telemetry.InitOpenTelemetry(
		context.Background(),
		"atp-api",
		cfg.OTELEndpoint,
	)
	if err != nil {
		logger.Error("Failed to initialize OpenTelemetry", "error", err)
	}
	defer cleanup()

	// Initialize database
	db, err := database.Connect(cfg.Database)
	if err != nil {
		logger.Fatal("Failed to connect to database", "error", err)
	}

	// Run migrations
	if err := database.Migrate(db, "file://migrations"); err != nil {
		logger.Fatal("Failed to run migrations", "error", err)
	}

	// Initialize Redis
	redisClient, err := redis.Connect(cfg.Redis)
	if err != nil {
		logger.Fatal("Failed to connect to Redis", "error", err)
	}

	// Initialize services
	authService := auth.NewService(db, cfg.JWT)
	brokerService := broker.NewService(db, redisClient, logger)
	portfolioService := portfolio.NewService(db, redisClient, logger)

	// Initialize Gin router
	if cfg.Env == "production" {
		gin.SetMode(gin.ReleaseMode)
	}
	router := gin.New()

	// Middleware
	router.Use(gin.Recovery())
	router.Use(logger.GinMiddleware())
	if telemetryProvider != nil {
		router.Use(telemetryProvider.GinMiddleware())
	}
	// CORS middleware setup here

	// Health check
	router.GET("/healthz", func(c *gin.Context) {
		// Check DB & Redis
		c.JSON(http.StatusOK, gin.H{"status": "healthy"})
	})

	// Setup routes (auth, portfolios, broker, orders, strategies...)

	// Start scheduler for refresh trigger
	interval := time.Duration(cfg.RefreshIntervalMinutes) * time.Minute
	sch := scheduler.New(interval, logger)
	sch.DataIngestion = func(ctx context.Context) error {
		// fetch market data
		return nil
	}
	sch.PortfolioEval = func(ctx context.Context) error {
		// recalculate positions
		return nil
	}
	sch.StrategyEval = func(ctx context.Context) error {
		// run strategies
		return nil
	}
	go sch.Start(context.Background())

	// Start server
	srv := &http.Server{
		Addr:    fmt.Sprintf(":%d", cfg.Port),
		Handler: router,
	}
	go func() {
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			logger.Fatal("Server error", "error", err)
		}
	}()

	// Graceful shutdown
	stop := make(chan os.Signal, 1)
	signal.Notify(stop, syscall.SIGINT, syscall.SIGTERM)
	<-stop
	logger.Info("Shutting down server...")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := srv.Shutdown(ctx); err != nil {
		logger.Fatal("Shutdown error", "error", err)
	}
}
