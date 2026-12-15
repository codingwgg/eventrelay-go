package worker

import (
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

func TestParseMessage(t *testing.T) {
	msg := redis.XMessage{Values: map[string]interface{}{
		"outbox_id":    "outbox-1",
		"event_id":     "event-1",
		"cycle_no":     "2",
		"delivery_seq": int64(3),
	}}

	delivery, err := parseMessage(msg)
	if err != nil {
		t.Fatalf("parseMessage() error = %v", err)
	}
	if delivery.OutboxID != "outbox-1" || delivery.EventID != "event-1" || delivery.CycleNo != 2 || delivery.DeliverySeq != 3 {
		t.Fatalf("unexpected delivery: %+v", delivery)
	}
}

func TestParseMessageRejectsMalformedFence(t *testing.T) {
	tests := []redis.XMessage{
		{Values: map[string]interface{}{}},
		{Values: map[string]interface{}{"outbox_id": "", "event_id": "e", "cycle_no": "1", "delivery_seq": "1"}},
		{Values: map[string]interface{}{"outbox_id": "o", "event_id": "e", "cycle_no": "0", "delivery_seq": "1"}},
		{Values: map[string]interface{}{"outbox_id": "o", "event_id": "e", "cycle_no": "1", "delivery_seq": "bad"}},
	}
	for _, msg := range tests {
		if _, err := parseMessage(msg); err == nil {
			t.Fatalf("parseMessage(%v) accepted malformed message", msg.Values)
		}
	}
}

func TestRetryDelayHonorsBoundedRetryAfter(t *testing.T) {
	if got := retryDelay(1, 2*time.Second); got != 2*time.Second {
		t.Fatalf("retryDelay() = %s, want 2s", got)
	}
	if got := retryDelay(1, 16*time.Minute); got != 5*time.Second {
		t.Fatalf("retryDelay() = %s, want standard 5s", got)
	}
	if got := retryDelay(2, 0); got != 30*time.Second {
		t.Fatalf("retryDelay() = %s, want standard 30s", got)
	}
}

func TestContainsBusyGroup(t *testing.T) {
	if !containsBusyGroup(assertError("BUSYGROUP Consumer Group name already exists")) {
		t.Fatal("BUSYGROUP error was not recognized")
	}
	if containsBusyGroup(assertError("connection refused")) {
		t.Fatal("unrelated error was recognized as BUSYGROUP")
	}
}

type assertError string

func (e assertError) Error() string { return string(e) }
