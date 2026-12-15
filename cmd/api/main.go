package main

import (
	"context"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/redis/go-redis/v9"
	"github.com/codingwgg/eventrelay-go/internal/config"
	"github.com/codingwgg/eventrelay-go/internal/event"
	"github.com/codingwgg/eventrelay-go/internal/httpapi"
	"github.com/codingwgg/eventrelay-go/internal/observability"
	"github.com/codingwgg/eventrelay-go/internal/provider"
	"github.com/codingwgg/eventrelay-go/internal/provider/demo"
	stripeprovider "github.com/codingwgg/eventrelay-go/internal/provider/stripe"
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
	api := &httpapi.API{Repo: event.NewRepository(db), Config: cfg, Metrics: metrics, Logger: logger, Providers: map[string]provider.Provider{}}
	api.Providers["demo"] = demo.Provider{Secret: cfg.DemoWebhookSecret, Tolerance: cfg.SignatureTolerance}
	api.Providers["stripe"] = stripeprovider.Provider{Secret: cfg.StripeWebhookSecret, Tolerance: cfg.SignatureTolerance}
	api.SetRedisReady(func(ctx context.Context) bool { return rdb.Ping(ctx).Err() == nil })
	server := &http.Server{Addr: cfg.HTTPAddr, Handler: api.Router(), ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 15 * time.Second, WriteTimeout: 15 * time.Second, IdleTimeout: 60 * time.Second}
	go func() {
		logger.Info("api listening", "addr", cfg.HTTPAddr)
		if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			logger.Error("api", "error", err)
			cancel()
		}
	}()
	<-ctx.Done()
	shutdownCtx, stop := context.WithTimeout(context.Background(), cfg.ShutdownGracePeriod)
	defer stop()
	_ = server.Shutdown(shutdownCtx)
}
