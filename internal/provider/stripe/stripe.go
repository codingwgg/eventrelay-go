package stripeprovider

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"time"

	"github.com/stripe/stripe-go/v81/webhook"
	"github.com/codingwgg/eventrelay-go/internal/event"
	"github.com/codingwgg/eventrelay-go/internal/provider"
)

type Provider struct {
	Secret    string
	Tolerance time.Duration
}

func (p Provider) VerifyAndParse(_ context.Context, headers http.Header, rawBody []byte) (event.IncomingEvent, error) {
	signature := headers.Get("Stripe-Signature")
	if signature == "" {
		return event.IncomingEvent{}, &provider.Error{Class: provider.ErrorSignature, Err: fmt.Errorf("missing Stripe-Signature")}
	}
	tolerance := p.Tolerance
	if tolerance <= 0 {
		tolerance = webhook.DefaultTolerance
	}
	stripeEvent, err := webhook.ConstructEventWithTolerance(rawBody, signature, p.Secret, tolerance)
	if err != nil {
		return event.IncomingEvent{}, &provider.Error{Class: provider.ErrorSignature, Err: fmt.Errorf("stripe signature: %w", err)}
	}
	var envelope struct {
		ID      string `json:"id"`
		Type    string `json:"type"`
		Created int64  `json:"created"`
	}
	if err := json.Unmarshal(rawBody, &envelope); err != nil || envelope.ID == "" || envelope.Type == "" {
		return event.IncomingEvent{}, &provider.Error{Class: provider.ErrorValidation, Err: fmt.Errorf("invalid Stripe event payload")}
	}
	_ = stripeEvent
	occurred := unixTime(envelope.Created)
	return event.IncomingEvent{ExternalEventID: envelope.ID, EventType: envelope.Type, OccurredAt: occurred, RawPayload: rawBody}, nil
}

func unixTime(value int64) *time.Time {
	if value == 0 {
		return nil
	}
	t := time.Unix(value, 0).UTC()
	return &t
}
