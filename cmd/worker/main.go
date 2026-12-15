package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/redis/go-redis/v9"
	"github.com/codingwgg/eventrelay-go/internal/config"
	"github.com/codingwgg/eventrelay-go/internal/downstream"
	"github.com/codingwgg/eventrelay-go/internal/event"
	"github.com/codingwgg/eventrelay-go/internal/health"
	"github.com/codingwgg/eventrelay-go/internal/observability"
	mysqlstorage "github.com/codingwgg/eventrelay-go/internal/storage/mysql"
	"github.com/codingwgg/eventrelay-go/internal/worker"
)

func main() {
	logger := observability.NewLogger(os.Stdout)
	cfg, err := config.Load()
	if err != nil {
		logger.Error("configuration", "error", err)
		os.Exit(1)
	}
	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()
	db, err := mysqlstorage.Open(ctx, cfg.MySQLDSN)
	if err != nil {
		logger.Error("mysql", "error", err)
		os.Exit(1)
	}
	defer db.Close()
	rdb := redis.NewClient(&redis.Options{Addr: cfg.RedisAddr, Password: cfg.RedisPassword, DB: cfg.RedisDB, ReadTimeout: cfg.RedisCommandTimeout, WriteTimeout: cfg.RedisCommandTimeout})
	defer rdb.Close()
	metrics := observability.NewMetrics(prometheus.DefaultRegisterer)
	observability.StartMetricsServer(ctx, cfg.MetricsAddr, prometheus.DefaultGatherer, logger)
	sink, err := downstream.New(cfg.DownstreamURL, 10*time.Second, cfg.RetryAfterMaximum)
	if err != nil {
		logger.Error("downstream", "error", err)
		os.Exit(1)
	}
	w := &worker.Worker{Repo: event.NewRepository(db), Redis: rdb, Downstream: sink, Config: cfg, Logger: logger, ID: fmt.Sprintf("worker-%d", os.Getpid()), Metrics: metrics}
	health.Start(ctx, cfg.HealthAddr, db, rdb)
	if err := w.Run(ctx); err != nil {
		logger.Error("worker", "error", err)
		os.Exit(1)
	}
}
