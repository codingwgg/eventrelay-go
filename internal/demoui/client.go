package demoui

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

type Client struct {
	base, token string
	http        *http.Client
}
type UpstreamError struct{ Status int }

func (e *UpstreamError) Error() string {
	switch e.Status {
	case 401, 403:
		return "Demo UI authentication configuration error"
	case 404:
		return "Event not found"
	case 409:
		return "Event can no longer be replayed. Refresh the event status."
	case 400:
		return "Invalid request. Check your filters or replay reason."
	default:
		return "EventRelay API unavailable"
	}
}
func NewClient(base, token string) (*Client, error) {
	u, err := url.Parse(base)
	if err != nil || u.Host == "" || (u.Scheme != "http" && u.Scheme != "https") || u.User != nil || u.RawQuery != "" || u.Fragment != "" || strings.TrimSpace(token) == "" {
		return nil, errors.New("EVENTRELAY_API_URL and EVENTRELAY_ADMIN_TOKEN must be configured")
	}
	return &Client{base: strings.TrimRight(base, "/"), token: token, http: &http.Client{Timeout: 5 * time.Second, CheckRedirect: func(_ *http.Request, _ []*http.Request) error { return http.ErrUseLastResponse }}}, nil
}
func (c *Client) request(ctx context.Context, method, path string, body io.Reader, dest any) (int, error) {
	r, err := http.NewRequestWithContext(ctx, method, c.base+path, body)
	if err != nil {
		return 0, &UpstreamError{}
	}
	r.Header.Set("Authorization", "Bearer "+c.token)
	r.Header.Set("Content-Type", "application/json")
	resp, err := c.http.Do(r)
	if err != nil {
		return 0, &UpstreamError{}
	}
	defer resp.Body.Close()
	if obs, ok := ctx.Value(observationKey{}).(*observation); ok {
		obs.upstream = resp.StatusCode
	}
	if resp.StatusCode != 200 {
		return resp.StatusCode, &UpstreamError{Status: resp.StatusCode}
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 16<<20)).Decode(dest); err != nil {
		return 200, &UpstreamError{}
	}
	return 200, nil
}
