package downstream

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/codingwgg/eventrelay-go/internal/event"
)

type Client struct {
	URL        *url.URL
	HTTP       *http.Client
	Timeout    time.Duration
	RetryAfter time.Duration
}

type Result struct {
	Outcome      string
	HTTPStatus   *int
	ErrorClass   *string
	ErrorMessage *string
	RetryAfter   time.Duration
}

func New(rawURL string, timeout, maxRetryAfter time.Duration) (*Client, error) {
	u, err := url.Parse(rawURL)
	if err != nil || u.Scheme == "" || u.Host == "" {
		return nil, fmt.Errorf("invalid downstream URL")
	}
	return &Client{URL: u, Timeout: timeout, RetryAfter: maxRetryAfter, HTTP: &http.Client{Timeout: timeout, CheckRedirect: func(_ *http.Request, _ []*http.Request) error { return http.ErrUseLastResponse }}}, nil
}

func (c *Client) Send(ctx context.Context, e event.Event, attempt event.Attempt) Result {
	body := map[string]any{"event_id": e.ID, "provider": e.Provider, "external_event_id": e.ExternalEventID, "event_type": e.EventType, "received_at": e.ReceivedAt.Format(time.RFC3339Nano), "occurred_at": e.OccurredAt, "payload": json.RawMessage(e.RawPayload)}
	b, err := json.Marshal(body)
	if err != nil {
		return failed("internal", "invalid delivery request", nil)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.URL.String(), bytes.NewReader(b))
	if err != nil {
		return failed("internal", "invalid delivery request", nil)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Idempotency-Key", e.Provider+":"+e.ExternalEventID)
	req.Header.Set("X-EventRelay-Cycle", strconv.Itoa(e.CycleNo))
	req.Header.Set("X-EventRelay-Attempt", strconv.Itoa(attempt.AttemptNo))
	req.Header.Set("X-EventRelay-Outbox-ID", attempt.OutboxID)
	resp, err := c.HTTP.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return failed("timeout", ctx.Err().Error(), nil)
		}
		return failed("downstream_retryable", "downstream transport failure", nil)
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
	status := resp.StatusCode
	if status >= 200 && status < 300 {
		return Result{Outcome: "success", HTTPStatus: &status}
	}
	if status == 408 || status == 425 || status == 429 || status >= 500 {
		delay := time.Duration(0)
		if status == 429 {
			delay = parseRetryAfter(resp.Header.Get("Retry-After"))
			if delay > c.RetryAfter {
				delay = c.RetryAfter
			}
		}
		return failed("downstream_retryable", fmt.Sprintf("downstream returned HTTP %d", status), &statusWithDelay{status: status, delay: delay})
	}
	return failed("downstream_permanent", fmt.Sprintf("downstream returned HTTP %d", status), &statusWithDelay{status: status})
}

type statusWithDelay struct {
	status int
	delay  time.Duration
}

func failed(class, msg string, detail interface{}) Result {
	var status *int
	var delay time.Duration
	if v, ok := detail.(*statusWithDelay); ok {
		status = &v.status
		delay = v.delay
	}
	return Result{Outcome: map[bool]string{true: "retryable_failure", false: "permanent_failure"}[class == "downstream_retryable" || class == "timeout"], HTTPStatus: status, ErrorClass: &class, ErrorMessage: &msg, RetryAfter: delay}
}
func parseRetryAfter(raw string) time.Duration {
	if n, err := strconv.Atoi(strings.TrimSpace(raw)); err == nil && n >= 0 {
		return time.Duration(n) * time.Second
	}
	if t, err := http.ParseTime(raw); err == nil {
		d := time.Until(t)
		if d > 0 {
			return d
		}
	}
	return 0
}
func valueOrEmpty(v *string) string {
	if v == nil {
		return ""
	}
	return *v
}
