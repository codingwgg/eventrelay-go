package main

import (
	"context"
	"github.com/codingwgg/eventrelay-go/internal/demoui"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	client, err := demoui.NewClient(os.Getenv("EVENTRELAY_API_URL"), os.Getenv("EVENTRELAY_ADMIN_TOKEN"))
	if err != nil {
		logger.Error("configuration", "error", err)
		os.Exit(1)
	}
	addr := os.Getenv("DEMO_UI_ADDR")
	if addr == "" {
		addr = ":8083"
	}
	srv := &http.Server{Addr: addr, Handler: demoui.New(client, logger), ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 10 * time.Second, WriteTimeout: 20 * time.Second, IdleTimeout: 60 * time.Second}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	go func() {
		<-ctx.Done()
		shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		srv.Shutdown(shutdown)
	}()
	logger.Info("demo UI listening", "addr", addr)
	if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		logger.Error("demo UI stopped")
		os.Exit(1)
	}
}
