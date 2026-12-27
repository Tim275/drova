package events

import (
	"context"
	"testing"

	"go.uber.org/zap"
)

func TestHandlers_BrokenMessageIsAnError(t *testing.T) {
	log := zap.NewNop().Sugar()
	c := &DriverConsumer{log: log}
	handlers := map[string]func(context.Context, []byte) error{
		"response":  c.handleDriverResponse,
		"completed": c.handleTripCompleted,
		"cancelled": c.handleTripCancelled,
		"status":    c.handleStatusUpdate("in_progress"),
		"paid":      (&PaymentConsumer{log: log}).handlePaymentSuccess,
	}
	for name, handle := range handlers {
		for _, payload := range []string{`{"data":`, `{"data":"bm8="}`} {
			if handle(context.Background(), []byte(payload)) == nil {
				t.Errorf("%s: %s was swallowed", name, payload)
			}
		}
	}
}
