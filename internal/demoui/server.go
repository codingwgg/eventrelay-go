package demoui

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/subtle"
	"embed"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"html/template"
	"io/fs"
	"log/slog"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
)

//go:embed templates/*.html static/*
var assets embed.FS

type Server struct {
	client *Client
	log    *slog.Logger
	views  *template.Template
}
type observationKey struct{}
type observation struct{ upstream int }
type responseWriter struct {
	http.ResponseWriter
	status int
}

func (w *responseWriter) WriteHeader(status int) {
	if w.status == 0 {
		w.status = status
		w.ResponseWriter.WriteHeader(status)
	}
}
func (w *responseWriter) Write(b []byte) (int, error) {
	if w.status == 0 {
		w.WriteHeader(200)
	}
	return w.ResponseWriter.Write(b)
}

type page struct {
	Title, Kind, Error, CSRF, Next, Notice string
	Summary                                map[string]int64
	Total                                  int64
	Events                                 []map[string]any
	Detail                                 map[string]any
	Query                                  url.Values
}

func New(client *Client, logger *slog.Logger) http.Handler {
	funcs := template.FuncMap{
		"label":  func(v any) string { return strings.ReplaceAll(fmt.Sprint(v), "_", " ") },
		"pretty": func(v any) string { b, _ := json.MarshalIndent(v, "", "  "); return string(b) },
		"time": func(v any) string {
			if v == nil {
				return "—"
			}
			t, err := time.Parse(time.RFC3339Nano, fmt.Sprint(v))
			if err != nil {
				return "—"
			}
			return t.UTC().Format("02 Jan 2006 · 15:04:05 UTC")
		},
		"value": func(v any) any {
			if v == nil || v == "" {
				return "—"
			}
			return v
		},
	}
	s := &Server{client: client, log: logger, views: template.Must(template.New("layout").Funcs(funcs).ParseFS(assets, "templates/*.html"))}
	r := chi.NewRouter()
	r.Use(func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			started := time.Now()
			id := uuid.NewString()
			obs := &observation{}
			r = r.WithContext(context.WithValue(r.Context(), observationKey{}, obs))
			out := &responseWriter{ResponseWriter: w}
			w.Header().Set("X-Request-ID", id)
			next.ServeHTTP(out, r)
			s.log.Info("demo UI request", "request_id", id, "route", chi.RouteContext(r.Context()).RoutePattern(), "status", out.status, "latency", time.Since(started), "upstream_status", obs.upstream)
		})
	})
	static, _ := fs.Sub(assets, "static")
	r.Handle("/static/*", http.StripPrefix("/static/", http.FileServer(http.FS(static))))
	r.Get("/health/live", func(w http.ResponseWriter, r *http.Request) { w.Write([]byte("ok")) })
	r.Get("/health/ready", func(w http.ResponseWriter, r *http.Request) {
		var summary map[string]int64
		_, err := client.request(r.Context(), "GET", "/v1/admin/summary", nil, &summary)
		if err != nil {
			http.Error(w, err.Error(), 503)
			return
		}
		w.Write([]byte("ok"))
	})
	r.Get("/", s.overview)
	r.Get("/events", s.events)
	r.Get("/events/{id}", s.detail)
	r.Post("/events/{id}/replay", s.replay)
	return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("Content-Security-Policy", "default-src 'self'; script-src 'self'; style-src 'self'; frame-ancestors 'none'; base-uri 'none'; form-action 'self'")
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.Header().Set("Referrer-Policy", "no-referrer")
		r.ServeHTTP(w, req)
	})
}
func (s *Server) render(w http.ResponseWriter, r *http.Request, p page, status, upstream int) {
	if cookie, err := r.Cookie("demo_csrf"); err == nil && len(cookie.Value) == 64 {
		p.CSRF = cookie.Value
	} else {
		var b [32]byte
		if _, err := rand.Read(b[:]); err != nil {
			http.Error(w, "Unable to create session", 500)
			return
		}
		p.CSRF = hex.EncodeToString(b[:])
		http.SetCookie(w, &http.Cookie{Name: "demo_csrf", Value: p.CSRF, Path: "/", HttpOnly: true, SameSite: http.SameSiteStrictMode, Secure: r.TLS != nil})
	}
	var b bytes.Buffer
	if err := s.views.ExecuteTemplate(&b, "layout", p); err != nil {
		http.Error(w, "Unable to render dashboard", 500)
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.WriteHeader(status)
	w.Write(b.Bytes())
}
func (s *Server) fail(w http.ResponseWriter, r *http.Request, err error, upstream int) {
	status := 502
	if upstream == 404 || upstream == 409 || upstream == 400 {
		status = upstream
	}
	s.render(w, r, page{Title: "Connection needs attention", Error: err.Error()}, status, upstream)
}
func (s *Server) overview(w http.ResponseWriter, r *http.Request) {
	p := page{Title: "Overview", Kind: "overview"}
	status, err := s.client.request(r.Context(), "GET", "/v1/admin/summary", nil, &p.Summary)
	if err != nil {
		s.fail(w, r, err, status)
		return
	}
	for _, n := range p.Summary {
		p.Total += n
	}
	var list struct {
		Events []map[string]any `json:"events"`
	}
	status, err = s.client.request(r.Context(), "GET", "/v1/admin/events?limit=10", nil, &list)
	if err != nil {
		s.fail(w, r, err, status)
		return
	}
	p.Events = list.Events
	s.render(w, r, p, 200, status)
}
func (s *Server) events(w http.ResponseWriter, r *http.Request) {
	q := url.Values{"limit": {"25"}}
	for _, key := range []string{"status", "provider", "event_type", "cursor"} {
		if v := r.URL.Query().Get(key); v != "" {
			q.Set(key, v)
		}
	}
	var list struct {
		Events []map[string]any `json:"events"`
		Next   string           `json:"next_cursor"`
	}
	status, err := s.client.request(r.Context(), "GET", "/v1/admin/events?"+q.Encode(), nil, &list)
	if err != nil {
		s.fail(w, r, err, status)
		return
	}
	p := page{Title: "Events", Kind: "events", Events: list.Events, Query: r.URL.Query()}
	if list.Next != "" {
		q.Set("cursor", list.Next)
		p.Next = "/events?" + q.Encode()
	}
	s.render(w, r, p, 200, status)
}
func eventPath(r *http.Request) (string, error) {
	id := chi.URLParam(r, "id")
	if _, err := uuid.Parse(id); err != nil {
		return "", &UpstreamError{Status: 404}
	}
	return "/v1/admin/events/" + id, nil
}
func (s *Server) detail(w http.ResponseWriter, r *http.Request) {
	path, err := eventPath(r)
	if err != nil {
		s.fail(w, r, err, 404)
		return
	}
	p := page{Title: "Event detail", Kind: "detail"}
	status, err := s.client.request(r.Context(), "GET", path, nil, &p.Detail)
	if err != nil {
		s.fail(w, r, err, status)
		return
	}
	if r.URL.Query().Get("replayed") == "1" {
		p.Notice = "Replay accepted. The current cycle and replay history are shown below."
	}
	s.render(w, r, p, 200, status)
}
func (s *Server) replay(w http.ResponseWriter, r *http.Request) {
	path, err := eventPath(r)
	if err != nil {
		s.fail(w, r, err, 404)
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, 4096)
	if err := r.ParseForm(); err != nil {
		http.Error(w, "Invalid form", 400)
		return
	}
	cookie, err := r.Cookie("demo_csrf")
	origin, originErr := url.Parse(r.Header.Get("Origin"))
	if err != nil || len(cookie.Value) != 64 || subtle.ConstantTimeCompare([]byte(cookie.Value), []byte(r.PostForm.Get("csrf"))) != 1 || originErr != nil || origin.Host != r.Host || (origin.Scheme != "http" && origin.Scheme != "https") {
		http.Error(w, "Replay request could not be verified. Refresh the page.", 403)
		return
	}
	reason := strings.TrimSpace(r.PostForm.Get("reason"))
	if reason == "" || len(reason) > 1024 {
		http.Error(w, "A reason of 1–1024 bytes is required", 400)
		return
	}
	body, _ := json.Marshal(map[string]string{"reason": reason})
	var result map[string]any
	status, err := s.client.request(r.Context(), "POST", path+"/replay", bytes.NewReader(body), &result)
	if err != nil {
		s.fail(w, r, err, status)
		return
	}
	http.Redirect(w, r, "/events/"+chi.URLParam(r, "id")+"?replayed=1", http.StatusSeeOther)
}
