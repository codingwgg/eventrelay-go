package demo

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/codingwgg/eventrelay-go/internal/event"
	"github.com/codingwgg/eventrelay-go/internal/provider"
)

type Provider struct {
	Secret    string
	Tolerance time.Duration
}

func (p Provider) VerifyAndParse(_ context.Context, headers http.Header, rawBody []byte) (event.IncomingEvent, error) {
	id := strings.TrimSpace(headers.Get("X-Webhook-Id"))
	timestampRaw := strings.TrimSpace(headers.Get("X-Webhook-Timestamp"))
	signature := strings.TrimSpace(headers.Get("X-Webhook-Signature"))
	if id == "" || timestampRaw == "" || signature == "" {
		return event.IncomingEvent{}, &provider.Error{Class: provider.ErrorSignature, Err: fmt.Errorf("missing demo webhook signature headers")}
	}
	timestamp, err := strconv.ParseInt(timestampRaw, 10, 64)
	if err != nil || time.Since(time.Unix(timestamp, 0)) > p.Tolerance || time.Since(time.Unix(timestamp, 0)) < -p.Tolerance {
		return event.IncomingEvent{}, &provider.Error{Class: provider.ErrorSignature, Err: fmt.Errorf("invalid webhook timestamp")}
	}
	mac := hmac.New(sha256.New, []byte(p.Secret))
	_, _ = mac.Write([]byte(timestampRaw + "."))
	_, _ = mac.Write(rawBody)
	expected := mac.Sum(nil)
	provided := strings.TrimPrefix(signature, "v1=")
	if provided == signature {
		return event.IncomingEvent{}, &provider.Error{Class: provider.ErrorSignature, Err: fmt.Errorf("unsupported webhook signature version")}
	}
	providedBytes, err := hex.DecodeString(provided)
	if err != nil || !hmac.Equal(expected, providedBytes) {
		return event.IncomingEvent{}, &provider.Error{Class: provider.ErrorSignature, Err: fmt.Errorf("invalid webhook signature")}
	}
	return event.IncomingEvent{ExternalEventID: id, EventType: "demo.event", RawPayload: rawBody}, nil
}
