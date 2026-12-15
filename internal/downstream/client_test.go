package downstream

import (
	"context"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/codingwgg/eventrelay-go/internal/event"
)

func TestClientClassifiesRetryableAndPropagatesKey(t *testing.T) {
	var gotKey string
	c, err := New("http://sink.invalid/events", time.Second, 15*time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	c.HTTP.Transport = roundTripFunc(func(r *http.Request) (*http.Response, error) {
		gotKey = r.Header.Get("Idempotency-Key")
		return &http.Response{StatusCode: http.StatusTooManyRequests, Header: http.Header{"Retry-After": []string{"3"}}, Body: io.NopCloser(strings.NewReader("busy")), Request: r}, nil
	})
	e := event.Event{ID: "id", Provider: "demo", ExternalEventID: "external", EventType: "demo.event", RawPayload: []byte(`{}`), ReceivedAt: time.Now()}
	r := c.Send(context.Background(), e, event.Attempt{AttemptNo: 1})
	if r.Outcome != "retryable_failure" {
		t.Fatalf("outcome = %q", r.Outcome)
	}
	if r.RetryAfter != 3*time.Second {
		t.Fatalf("retry after = %s", r.RetryAfter)
	}
	if gotKey != "demo:external" {
		t.Fatalf("idempotency key = %q", gotKey)
	}
}

func TestClientDoesNotFollowRedirects(t *testing.T) {
	c, err := New("http://sink.invalid/events", time.Second, 15*time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	c.HTTP.Transport = roundTripFunc(func(r *http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: http.StatusTemporaryRedirect, Header: http.Header{"Location": []string{"/next"}}, Body: io.NopCloser(strings.NewReader("redirect")), Request: r}, nil
	})
	e := event.Event{ID: "id", Provider: "demo", ExternalEventID: "external", EventType: "demo.event", RawPayload: []byte(`{}`), ReceivedAt: time.Now()}
	r := c.Send(context.Background(), e, event.Attempt{AttemptNo: 1})
	if r.Outcome != "permanent_failure" || r.HTTPStatus == nil || *r.HTTPStatus != http.StatusTemporaryRedirect {
		t.Fatalf("result = %+v", r)
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestTransportFailureRedactsDestination(t *testing.T) {
	client, err := New("https://sink.invalid/path?signature=private", time.Second, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	client.HTTP.Transport = roundTripFunc(func(*http.Request) (*http.Response, error) {
		return nil, io.ErrUnexpectedEOF
	})
	r := client.Send(context.Background(), event.Event{RawPayload: []byte("{}")}, event.Attempt{})
	if r.Outcome != "retryable_failure" || r.ErrorMessage == nil || strings.Contains(*r.ErrorMessage, "private") || strings.Contains(*r.ErrorMessage, "sink.invalid") {
		t.Fatalf("unsafe transport classification: %+v", r)
	}
}
