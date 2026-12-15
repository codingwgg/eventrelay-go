package stripeprovider

import (
	"context"
	"fmt"
	"net/http"
	"testing"
	"time"

	"github.com/stripe/stripe-go/v81"
	"github.com/stripe/stripe-go/v81/webhook"
)

func TestStripeSignature(t *testing.T) {
	p := Provider{Secret: "synthetic-secret", Tolerance: time.Minute}
	body := []byte(fmt.Sprintf(`{"id":"evt_demo","type":"customer.updated","object":"event","created":123,"api_version":"%s"}`, stripe.APIVersion))
	sign := func(at time.Time) http.Header {
		payload := webhook.GenerateTestSignedPayload(&webhook.UnsignedPayload{Payload: body, Secret: p.Secret, Timestamp: at})
		return http.Header{"Stripe-Signature": {payload.Header}}
	}
	headers := sign(time.Now())
	got, err := p.VerifyAndParse(context.Background(), headers, body)
	if err != nil || got.ExternalEventID != "evt_demo" || got.EventType != "customer.updated" || got.OccurredAt == nil || got.OccurredAt.Unix() != 123 {
		t.Fatalf("valid signature: %+v, %v", got, err)
	}
	for _, tc := range []struct {
		name    string
		headers http.Header
		data    []byte
	}{
		{"missing", nil, body},
		{"expired", sign(time.Now().Add(-10 * time.Minute)), body},
		{"modified", headers, append(body, ' ')},
	} {
		if _, err := p.VerifyAndParse(context.Background(), tc.headers, tc.data); err == nil {
			t.Errorf("%s signature accepted", tc.name)
		}
	}
}
