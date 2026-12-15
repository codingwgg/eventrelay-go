package main

import (
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"
)

type sink struct {
	mu       sync.Mutex
	success  map[string]struct{}
	attempts map[string]int
	requests map[string]int
	mode     string
	effects  int
	logger   *slog.Logger
}

func (s *sink) events(w http.ResponseWriter, r *http.Request) {
	key := r.Header.Get("Idempotency-Key")
	s.mu.Lock()
	if s.requests == nil {
		s.requests = make(map[string]int)
	}
	s.requests[key]++
	s.mu.Unlock()
	mode := r.Header.Get("X-Demo-Failure-Mode")
	if mode == "" {
		s.mu.Lock()
		mode = s.mode
		s.mu.Unlock()
	}
	if strings.HasPrefix(mode, "slow") {
		delay := 20 * time.Second
		if raw := strings.TrimPrefix(mode, "slow-"); raw != "" {
			if parsed, err := time.ParseDuration(raw); err == nil && parsed > 0 {
				delay = parsed
			}
		}
		time.Sleep(delay)
	}
	if mode == "always-400" {
		http.Error(w, "simulated permanent failure", http.StatusBadRequest)
		return
	}
	if mode == "always-500" {
		http.Error(w, "simulated retryable failure", http.StatusInternalServerError)
		return
	}
	if strings.HasPrefix(mode, "fail-first-") {
		n, _ := strconv.Atoi(strings.TrimPrefix(mode, "fail-first-"))
		s.mu.Lock()
		s.attempts[key]++
		seen := s.attempts[key]
		s.mu.Unlock()
		if seen <= n {
			http.Error(w, "simulated retryable failure", http.StatusInternalServerError)
			return
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.success[key]; ok {
		write(w, map[string]any{"ok": true, "duplicate": true})
		return
	}
	s.success[key] = struct{}{}
	s.effects++
	s.logger.Info("business effect", "idempotency_key", key, "effects", s.effects)
	write(w, map[string]any{"ok": true, "duplicate": false})
}

func (s *sink) setMode(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Mode string `json:"mode"`
	}
	if err := json.NewDecoder(io.LimitReader(r.Body, 1024)).Decode(&req); err != nil {
		http.Error(w, "invalid mode", http.StatusBadRequest)
		return
	}
	s.mu.Lock()
	s.mode = req.Mode
	s.mu.Unlock()
	write(w, map[string]any{"mode": req.Mode})
}
func (s *sink) stats(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if key := r.URL.Query().Get("idempotency_key"); key != "" {
		unique, effects := 0, 0
		if s.requests[key] > 0 {
			unique = 1
		}
		if _, ok := s.success[key]; ok {
			effects = 1
		}
		write(w, map[string]any{"http_attempts": s.requests[key], "unique_idempotency_keys": unique, "successful_business_effects": effects})
		return
	}
	requests := 0
	for _, count := range s.requests {
		requests += count
	}
	// Preserve legacy totals for integration consumers.
	write(w, map[string]any{"effects": s.effects, "keys": len(s.success), "http_attempts": requests, "unique_idempotency_keys": len(s.requests), "successful_business_effects": s.effects})
}
func write(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(v)
}
func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	s := &sink{success: map[string]struct{}{}, attempts: map[string]int{}, logger: logger}
	mux := http.NewServeMux()
	mux.HandleFunc("/events", s.events)
	mux.HandleFunc("/mode", s.setMode)
	mux.HandleFunc("/stats", s.stats)
	addr := os.Getenv("MOCK_SINK_ADDR")
	if addr == "" {
		addr = ":8082"
	}
	logger.Info("mock sink listening", "addr", addr)
	if err := http.ListenAndServe(addr, mux); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
