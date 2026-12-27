package events

import (
	"context"
	"testing"

	"go.uber.org/zap"
)

func TestHandlers_BrokenMessageIsAnError(t *testing.T) {
	c := &TripConsumer{log: zap.NewNop().Sugar()}
	handlers := map[string]func(context.Context, []byte) error{
		"find drivers": c.handleFindAndNotifyDrivers,
		"response":     c.handleDriverResponse,
		"cancelled":    c.handleTripCancelled,
		"completed":    c.handleTripCompleted,
	}
	for name, handle := range handlers {
		for _, payload := range []string{`{"data":`, `{"data":"bm8="}`} {
			if handle(context.Background(), []byte(payload)) == nil {
				t.Errorf("%s: %s was swallowed", name, payload)
			}
		}
	}
}
