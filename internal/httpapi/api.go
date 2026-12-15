package httpapi

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/codingwgg/eventrelay-go/internal/config"
	"github.com/codingwgg/eventrelay-go/internal/event"
	"github.com/codingwgg/eventrelay-go/internal/observability"
	"github.com/codingwgg/eventrelay-go/internal/provider"
)

type API struct {
	Repo       *event.Repository
	Providers  map[string]provider.Provider
	Config     config.Config
	Metrics    *observability.Metrics
	Logger     *slog.Logger
	redisReady func(context.Context) bool
}

func (a *API) Router() http.Handler {
	r := chi.NewRouter()
	r.Use(requestID, a.recoverer)
	r.Post("/v1/webhooks/demo", a.webhook("demo"))
	r.Post("/v1/webhooks/stripe", a.webhook("stripe"))
	r.Get("/health/live", a.live)
	r.Get("/health/ready", a.ready)
	r.Get("/metrics", promhttp.Handler().ServeHTTP)
	r.Route("/v1/admin", func(r chi.Router) {
		r.Use(a.adminAuth)
		r.Get("/summary", a.summary)
		r.Get("/events", a.listEvents)
		r.Get("/events/{id}", a.getEvent)
		r.Post("/events/{id}/replay", a.replay)
	})
	return r
}

func (a *API) summary(w http.ResponseWriter, r *http.Request) {
	counts, err := a.Repo.StatusCounts(r.Context())
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, "database", "could not load summary")
		return
	}
	writeJSON(w, http.StatusOK, counts)
}

func requestID(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		id := r.Header.Get("X-Request-ID")
		if id == "" {
			id = fmt.Sprintf("%d", time.Now().UnixNano())
		}
		w.Header().Set("X-Request-ID", id)
		next.ServeHTTP(w, r.WithContext(withRequestID(r.Context(), id)))
	})
}

type requestIDKey struct{}

func withRequestID(ctx context.Context, id string) context.Context {
	return context.WithValue(ctx, requestIDKey{}, id)
}
func (a *API) recoverer(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer func() {
			if v := recover(); v != nil {
				a.Logger.Error("panic", "error", v)
				writeError(w, http.StatusInternalServerError, "internal", "internal server error")
			}
		}()
		next.ServeHTTP(w, r)
	})
}

func (a *API) webhook(name string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		a.Metrics.WebhookRequests.WithLabelValues(name, "received").Inc()
		r.Body = http.MaxBytesReader(w, r.Body, a.Config.MaxBodyBytes+1)
		body, err := io.ReadAll(r.Body)
		if err != nil {
			if strings.Contains(err.Error(), "too large") {
				writeError(w, http.StatusRequestEntityTooLarge, "validation", "payload exceeds 1 MB")
				return
			}
			writeError(w, http.StatusBadRequest, "validation", "invalid body")
			return
		}
		if int64(len(body)) > a.Config.MaxBodyBytes {
			writeError(w, http.StatusRequestEntityTooLarge, "validation", "payload exceeds 1 MB")
			return
		}
		incoming, err := a.Providers[name].VerifyAndParse(r.Context(), r.Header, body)
		if err != nil {
			var pe *provider.Error
			if errors.As(err, &pe) {
				if pe.Class == provider.ErrorSignature {
					a.Logger.Warn("webhook signature rejected", "provider", name, "error", pe.Error())
					a.Metrics.SignatureFailure.WithLabelValues(name).Inc()
					writeError(w, http.StatusUnauthorized, "signature", "invalid signature")
					return
				}
				writeError(w, http.StatusBadRequest, pe.Class, pe.Error())
				return
			}
			writeError(w, http.StatusBadRequest, "validation", "invalid webhook")
			return
		}
		if !json.Valid(body) {
			writeError(w, http.StatusBadRequest, "validation", "payload must be valid JSON")
			return
		}
		result, err := a.Repo.Ingest(r.Context(), name, incoming)
		if err != nil {
			a.Logger.Error("ingest failed", "provider", name, "error", err)
			writeError(w, http.StatusServiceUnavailable, "database", "event could not be durably stored")
			return
		}
		if result.Duplicate {
			a.Metrics.Duplicates.WithLabelValues(name).Inc()
			writeJSON(w, http.StatusOK, map[string]any{"accepted": true, "duplicate": true, "conflict": false, "event_id": result.Event.ID})
			return
		}
		if result.Conflict {
			a.Metrics.Conflicts.WithLabelValues(name).Inc()
			writeJSON(w, http.StatusOK, map[string]any{"accepted": false, "duplicate": false, "conflict": true, "event_id": result.Event.ID})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"accepted": true, "duplicate": false, "conflict": false, "event_id": result.Event.ID})
	}
}

func (a *API) adminAuth(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw := r.Header.Get("Authorization")
		if !strings.HasPrefix(raw, "Bearer ") {
			writeError(w, http.StatusUnauthorized, "unauthorized", "missing bearer token")
			return
		}
		provided := strings.TrimSpace(strings.TrimPrefix(raw, "Bearer "))
		if !secureEqual(provided, a.Config.AdminToken) {
			writeError(w, http.StatusUnauthorized, "unauthorized", "invalid bearer token")
			return
		}
		next.ServeHTTP(w, r)
	})
}
func secureEqual(a, b string) bool {
	ha := sha256.Sum256([]byte(a))
	hb := sha256.Sum256([]byte(b))
	return hmac.Equal(ha[:], hb[:])
}

func (a *API) getEvent(w http.ResponseWriter, r *http.Request) {
	d, err := a.Repo.Details(r.Context(), chi.URLParam(r, "id"))
	if errors.Is(err, event.ErrNotFound) {
		writeError(w, http.StatusNotFound, "not_found", "event not found")
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, "database", "could not load event")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"event": publicEvent(d.Event), "attempts": d.Attempts, "replays": d.Replays, "conflicts": d.Conflicts})
}
func (a *API) listEvents(w http.ResponseWriter, r *http.Request) {
	limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
	events, next, err := a.Repo.List(r.Context(), event.ListFilter{Status: r.URL.Query().Get("status"), Provider: r.URL.Query().Get("provider"), EventType: r.URL.Query().Get("event_type"), Limit: limit, Cursor: r.URL.Query().Get("cursor")})
	if err != nil {
		writeError(w, http.StatusBadRequest, "validation", err.Error())
		return
	}
	views := make([]any, 0, len(events))
	for _, e := range events {
		views = append(views, publicEvent(e))
	}
	writeJSON(w, http.StatusOK, map[string]any{"events": views, "next_cursor": next})
}

func publicEvent(e event.Event) map[string]any {
	view := map[string]any{
		"id": e.ID, "provider": e.Provider, "external_event_id": e.ExternalEventID,
		"event_type": e.EventType, "occurred_at": e.OccurredAt, "payload": json.RawMessage(e.PayloadJSON),
		"status": e.Status, "cycle_no": e.CycleNo, "delivery_seq": e.DeliverySeq,
		"attempt_count": e.AttemptCount, "replay_count": e.ReplayCount,
		"received_at": e.ReceivedAt, "last_attempt_at": e.LastAttemptAt,
		"next_attempt_at": e.NextAttemptAt, "processed_at": e.ProcessedAt,
		"dead_lettered_at": e.DeadLetteredAt, "last_error_class": e.LastErrorClass,
		"last_error_message": e.LastErrorMessage, "updated_at": e.UpdatedAt,
	}
	return view
}
func (a *API) replay(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Reason string `json:"reason"`
	}
	if err := json.NewDecoder(io.LimitReader(r.Body, 4096)).Decode(&req); err != nil || strings.TrimSpace(req.Reason) == "" {
		writeError(w, http.StatusBadRequest, "validation", "reason is required")
		return
	}
	fingerprint := fingerprintToken(a.Config.AuditFingerprintSecret, a.Config.AdminToken)
	e, err := a.Repo.Replay(r.Context(), chi.URLParam(r, "id"), req.Reason, "bearer", fingerprint)
	if errors.Is(err, event.ErrNotFound) {
		writeError(w, http.StatusNotFound, "not_found", "event not found")
		return
	}
	if errors.Is(err, event.ErrConflict) {
		writeError(w, http.StatusConflict, "conflict", "event is not dead_letter")
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, "database", "replay failed")
		return
	}
	a.Metrics.Replayed.WithLabelValues(e.Provider).Inc()
	writeJSON(w, http.StatusOK, map[string]any{"accepted": true, "event_id": e.ID, "cycle_no": e.CycleNo})
}
func fingerprintToken(secret, token string) string {
	m := hmac.New(sha256.New, []byte(secret))
	_, _ = m.Write([]byte(token))
	return hex.EncodeToString(m.Sum(nil))
}

func (a *API) live(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}
func (a *API) ready(w http.ResponseWriter, r *http.Request) {
	mysqlOK := a.Repo.Ping(r.Context()) == nil
	status := http.StatusOK
	redisStatus := "unavailable"
	if a.redisReady != nil && a.redisReady(r.Context()) {
		redisStatus = "ok"
	}
	if !mysqlOK {
		status = http.StatusServiceUnavailable
	}
	writeJSON(w, status, map[string]any{"status": map[bool]string{true: "ok", false: "degraded"}[mysqlOK && redisStatus == "ok"], "mysql": map[bool]string{true: "ok", false: "unavailable"}[mysqlOK], "redis": redisStatus})
}

// RedisReady is injected by the API command so the API can remain ready for durable ingestion during Redis outages.
func (a *API) SetRedisReady(fn func(context.Context) bool) { a.redisReady = fn }
func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
func writeError(w http.ResponseWriter, status int, code, message string) {
	writeJSON(w, status, map[string]any{"error": map[string]string{"code": code, "message": message}})
}
