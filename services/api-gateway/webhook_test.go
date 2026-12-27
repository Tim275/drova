package main

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/stripe/stripe-go/v81/webhook"
)

func TestHandleStripeWebhook_PublishFailure_AllowsStripeRetry(t *testing.T) {
	const secret = "test-signing-secret"
	t.Setenv("STRIPE_WEBHOOK_KEY", secret)

	mr := miniredis.RunT(t)
	prevRdb, prevPublish := gatewayRdb, publishPaymentSuccess
	gatewayRdb = redis.NewClient(&redis.Options{Addr: mr.Addr()})
	publishes := 0
	publishErr := errors.New("kafka down")
	publishPaymentSuccess = func(context.Context, []byte) error { publishes++; return publishErr }
	t.Cleanup(func() {
		gatewayRdb.Close()
		gatewayRdb, publishPaymentSuccess = prevRdb, prevPublish
	})

	signed := webhook.GenerateTestSignedPayload(&webhook.UnsignedPayload{
		Payload: []byte(`{"type":"checkout.session.completed","data":{"object":{"id":"cs_test_1","metadata":{"trip_id":"t1","user_id":"1","driver_id":"2"}}}}`),
		Secret:  secret,
	})
	deliver := func() int {
		r := httptest.NewRequest(http.MethodPost, "/webhook/stripe", bytes.NewReader(signed.Payload))
		r.Header.Set("Stripe-Signature", signed.Header)
		w := httptest.NewRecorder()
		handleStripeWebhook(w, r)
		return w.Code
	}

	if code := deliver(); code != http.StatusInternalServerError {
		t.Fatalf("publish failed: want 500, got %d", code)
	}
	publishErr = nil
	if code := deliver(); code != http.StatusOK || publishes != 2 {
		t.Fatalf("stripe retry: want 200 and a second publish, got %d after %d publishes", code, publishes)
	}
	if code := deliver(); code != http.StatusOK || publishes != 2 {
		t.Fatalf("duplicate: want 200 without publish, got %d after %d publishes", code, publishes)
	}
}

// SEPA and similar: completed arrives unpaid, the money days later or never.
func TestHandleStripeWebhook_DelayedPayment(t *testing.T) {
	const secret = "test-signing-secret"
	t.Setenv("STRIPE_WEBHOOK_KEY", secret)

	mr := miniredis.RunT(t)
	prevRdb, prevPublish := gatewayRdb, publishPaymentSuccess
	gatewayRdb = redis.NewClient(&redis.Options{Addr: mr.Addr()})
	publishes := 0
	publishPaymentSuccess = func(context.Context, []byte) error { publishes++; return nil }
	t.Cleanup(func() {
		gatewayRdb.Close()
		gatewayRdb, publishPaymentSuccess = prevRdb, prevPublish
	})

	steps := []struct {
		event, status string
		published     int
	}{
		{"checkout.session.completed", "unpaid", 0},
		{"checkout.session.async_payment_failed", "unpaid", 0},
		{"checkout.session.async_payment_succeeded", "paid", 1},
	}
	for _, step := range steps {
		signed := webhook.GenerateTestSignedPayload(&webhook.UnsignedPayload{
			Payload: []byte(`{"type":"` + step.event + `","data":{"object":{"id":"cs_test_1","payment_status":"` + step.status + `"}}}`),
			Secret:  secret,
		})
		r := httptest.NewRequest(http.MethodPost, "/webhook/stripe", bytes.NewReader(signed.Payload))
		r.Header.Set("Stripe-Signature", signed.Header)
		w := httptest.NewRecorder()
		handleStripeWebhook(w, r)
		if w.Code != http.StatusOK || publishes != step.published {
			t.Errorf("%s: status %d, %d publishes, want 200 and %d", step.event, w.Code, publishes, step.published)
		}
	}
}
