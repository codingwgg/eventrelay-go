package demoui

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"
)

const testID = "9bd34cfc-b647-43c6-b182-c0df96a9d0b4"
const testToken = "private-admin-token-not-for-browser"

func TestClient(t *testing.T) {
	for _, code := range []int{200, 401, 409, 500, 302} {
		t.Run(http.StatusText(code), func(t *testing.T) {
			up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Header.Get("Authorization") != "Bearer "+testToken {
					t.Error("missing server token")
				}
				w.WriteHeader(code)
				if code == 200 {
					io.WriteString(w, `{"accepted":true}`)
				} else {
					io.WriteString(w, testToken)
				}
			}))
			defer up.Close()
			c, _ := NewClient(up.URL, testToken)
			var result map[string]any
			status, err := c.request(context.Background(), "POST", "/v1/admin/events/"+testID+"/replay", strings.NewReader(`{"reason":"fixed"}`), &result)
			if status != code {
				t.Fatal(status)
			}
			if code == 200 {
				if err != nil || result["accepted"] != true {
					t.Fatal(result, err)
				}
			} else if err == nil || strings.Contains(err.Error(), testToken) {
				t.Fatal("unsafe or missing error", err)
			}
		})
	}
	t.Run("timeout", func(t *testing.T) {
		up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { <-r.Context().Done() }))
		defer up.Close()
		c, _ := NewClient(up.URL, testToken)
		c.http.Timeout = 10 * time.Millisecond
		var out any
		if _, err := c.request(context.Background(), "GET", "/", nil, &out); err == nil {
			t.Fatal("timeout ignored")
		}
	})
}

// Smoke traverses real HTTP browser -> BFF -> fake Admin API, including Replay.
// It does not replace the 17 database/Redis core integration scenarios.
func TestSmoke(t *testing.T) {
	var mu sync.Mutex
	state := "dead_letter"
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		if r.Header.Get("Authorization") != "Bearer "+testToken {
			t.Error("missing admin token")
			w.WriteHeader(401)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		e := map[string]any{"id": testID, "provider": "demo", "external_event_id": "demo-c", "event_type": "demo.event", "status": state, "cycle_no": 1, "delivery_seq": 3, "attempt_count": 3, "replay_count": 0, "received_at": "2026-09-07T10:00:00Z", "payload": map[string]any{"unsafe": "<script>alert(1)</script>"}}
		switch {
		case r.URL.Path == "/v1/admin/summary":
			json.NewEncoder(w).Encode(map[string]int{"received": 0, "processed": 12, "dead_letter": 1})
		case r.URL.Path == "/v1/admin/events":
			if r.URL.Query().Get("provider") == "stripe" && r.URL.Query().Get("cursor") != "next" {
				t.Error("cursor not forwarded")
			}
			json.NewEncoder(w).Encode(map[string]any{"events": []any{e}, "next_cursor": "next"})
		case r.Method == "POST":
			var req map[string]string
			json.NewDecoder(r.Body).Decode(&req)
			if req["reason"] != "fixed" {
				t.Error("reason not forwarded")
			}
			state = "processed"
			json.NewEncoder(w).Encode(map[string]any{"accepted": true, "cycle_no": 2})
		default:
			json.NewEncoder(w).Encode(map[string]any{"event": e, "attempts": []any{map[string]any{"attempt_no": 1, "cycle_no": 1, "outcome": "retryable_failure", "http_status": 500, "error_class": "http", "error_message": "<script>alert(1)</script>", "started_at": "2026-09-07T10:00:01Z"}}, "conflicts": []any{map[string]any{"occurrence_count": 2, "last_seen_at": "2026-09-07T10:00:01Z"}}, "replays": []any{map[string]any{"from_cycle": 1, "to_cycle": 2, "reason": "fixed", "created_at": "2026-09-07T10:00:02Z"}}})
		}
	}))
	defer up.Close()
	c, _ := NewClient(up.URL, testToken)
	ui := httptest.NewServer(New(c, slog.New(slog.NewTextHandler(io.Discard, nil))))
	defer ui.Close()
	var cookie *http.Cookie
	for _, path := range []string{"/", "/events", "/events?provider=stripe&cursor=next&status=dead_letter&event_type=demo.event", "/events/" + testID, "/health/ready", "/static/app.js", "/static/app.css"} {
		resp, err := http.Get(ui.URL + path)
		if err != nil {
			t.Fatal(err)
		}
		b, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode != 200 {
			t.Fatalf("%s: %d %s", path, resp.StatusCode, b)
		}
		if bytes.Contains(b, []byte(testToken)) || bytes.Contains(b, []byte("<script>alert")) {
			t.Fatal("secret or unescaped HTML")
		}
		if path == "/" && (!bytes.Contains(b, []byte("Total Events")) || bytes.Contains(b, []byte("Received · all events"))) {
			t.Fatal("overview must distinguish total events from the received state")
		}
		if path == "/events/"+testID {
			if !bytes.Contains(b, []byte("Confirm Replay")) || !bytes.Contains(b, []byte("Payload Conflict Detected")) {
				t.Fatal("missing detail actions")
			}
			cookie = resp.Cookies()[0]
		}
	}
	post := func(origin, csrf, reason string) int {
		form := url.Values{"csrf": {csrf}, "reason": {reason}}
		r, _ := http.NewRequest("POST", ui.URL+"/events/"+testID+"/replay", strings.NewReader(form.Encode()))
		r.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		r.Header.Set("Origin", origin)
		r.AddCookie(cookie)
		hc := &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
		resp, err := hc.Do(r)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		return resp.StatusCode
	}
	if post("https://evil.example", cookie.Value, "fixed") != 403 || post(ui.URL, "invalid", "fixed") != 403 || post(ui.URL, cookie.Value, " ") != 400 {
		t.Fatal("replay validation failed")
	}
	if post(ui.URL, cookie.Value, "fixed") != 303 {
		t.Fatal("replay failed")
	}
	resp, _ := http.Get(ui.URL + "/events/" + testID)
	b, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if bytes.Contains(b, []byte("Confirm Replay")) {
		t.Fatal("processed event exposes replay")
	}
}

func TestUnavailablePage(t *testing.T) {
	for _, code := range []int{401, 409, 500} {
		up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(code); io.WriteString(w, testToken) }))
		c, _ := NewClient(up.URL, testToken)
		var logs bytes.Buffer
		r := httptest.NewRequest("GET", "/", nil)
		w := httptest.NewRecorder()
		New(c, slog.New(slog.NewTextHandler(&logs, nil))).ServeHTTP(w, r)
		if w.Code == 200 || strings.Contains(w.Body.String(), testToken) || strings.Contains(logs.String(), testToken) {
			t.Fatal("unsafe error")
		}
		if !strings.Contains(w.Body.String(), (&UpstreamError{Status: code}).Error()) {
			t.Fatal("missing readable error")
		}
		up.Close()
	}
}
