package demo

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"net/http"
	"strconv"
	"testing"
	"time"
)

func TestVerifyAndParse(t *testing.T) {
	secret := "secret"
	body := []byte(`{"id":"x"}`)
	timestamp := strconv.FormatInt(time.Now().Unix(), 10)
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(timestamp + "."))
	mac.Write(body)
	h := make(http.Header)
	h.Set("X-Webhook-Id", "demo-1")
	h.Set("X-Webhook-Timestamp", timestamp)
	h.Set("X-Webhook-Signature", "v1="+hex.EncodeToString(mac.Sum(nil)))

	got, err := (Provider{Secret: secret, Tolerance: 5 * time.Minute}).VerifyAndParse(context.Background(), h, body)
	if err != nil {
		t.Fatalf("VerifyAndParse() error = %v", err)
	}
	if got.ExternalEventID != "demo-1" {
		t.Fatalf("external id = %q", got.ExternalEventID)
	}
}

func TestVerifyAndParseRejectsOldTimestamp(t *testing.T) {
	h := make(http.Header)
	h.Set("X-Webhook-Id", "demo-1")
	h.Set("X-Webhook-Timestamp", strconv.FormatInt(time.Now().Add(-10*time.Minute).Unix(), 10))
	h.Set("X-Webhook-Signature", "v1=00")
	_, err := (Provider{Secret: "secret", Tolerance: 5 * time.Minute}).VerifyAndParse(context.Background(), h, []byte(`{}`))
	if err == nil {
		t.Fatal("expected old timestamp to be rejected")
	}
}
