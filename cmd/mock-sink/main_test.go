package main

import (
	"encoding/json"
	"io"
	"log/slog"
	"net/http/httptest"
	"testing"
)

func TestScopedRetryStats(t *testing.T) {
	s := &sink{success: map[string]struct{}{}, attempts: map[string]int{}, logger: slog.New(slog.NewTextHandler(io.Discard, nil))}
	send := func(key string, want int) {
		t.Helper()
		r := httptest.NewRequest("POST", "/events", nil)
		r.Header.Set("Idempotency-Key", key)
		w := httptest.NewRecorder()
		s.events(w, r)
		if w.Code != want {
			t.Fatalf("status = %d, want %d", w.Code, want)
		}
	}
	// Earlier scenarios must not inflate the selected event's counters.
	send("demo:a", 200)
	send("demo:b", 200)
	s.mode = "fail-first-2"
	send("demo:c", 500)
	send("demo:c", 500)
	send("demo:c", 200)
	check := func(query string, attempts, keys, effects int) {
		t.Helper()
		w := httptest.NewRecorder()
		s.stats(w, httptest.NewRequest("GET", "/stats"+query, nil))
		var got map[string]int
		if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil {
			t.Fatal(err)
		}
		if got["http_attempts"] != attempts || got["unique_idempotency_keys"] != keys || got["successful_business_effects"] != effects {
			t.Fatalf("unexpected stats: %v", got)
		}
	}
	check("?idempotency_key=demo:c", 3, 1, 1)
	check("", 5, 3, 3)
	check("?idempotency_key=missing", 0, 0, 0)
	send("demo:c", 200)
	check("?idempotency_key=demo:c", 4, 1, 1)
}
