package main

import (
	"context"
	"os"
	"os/signal"
	"syscall"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/redis/go-redis/v9"
	"github.com/codingwgg/eventrelay-go/internal/config"
	"github.com/codingwgg/eventrelay-go/internal/event"
	"github.com/codingwgg/eventrelay-go/internal/health"
	"github.com/codingwgg/eventrelay-go/internal/observability"
	"github.com/codingwgg/eventrelay-go/internal/outbox"
	mysqlstorage "github.com/codingwgg/eventrelay-go/internal/storage/mysql"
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
	health.Start(ctx, cfg.HealthAddr, db, rdb)
	d := &outbox.Dispatcher{Repo: event.NewRepository(db), Redis: rdb, Config: cfg, Logger: logger, Metrics: metrics}
	if err := d.Run(ctx); err != nil {
		logger.Error("dispatcher", "error", err)
		os.Exit(1)
	}
}
