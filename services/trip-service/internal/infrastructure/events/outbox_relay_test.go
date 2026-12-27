package events

import (
	"context"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"drova/services/trip-service/internal/infrastructure/pgtest"
	"drova/shared/messaging"

	"go.uber.org/zap"
)

// The failed read aborts the transaction, so a published event could never be
// marked and would be sent again every second.
func TestOutboxDrain_BrokenReadPublishesNothing(t *testing.T) {
	broker, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = broker.Close() })
	var dialed atomic.Bool
	go func() {
		for {
			conn, err := broker.Accept()
			if err != nil {
				return
			}
			dialed.Store(true)
			_ = conn.Close()
		}
	}()
	k := messaging.NewKafka([]string{broker.Addr().String()})
	t.Cleanup(k.Close)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	db := pgtest.BrokenRead(t, "1", "topic", `{"trip_id":"t1"}`)
	NewOutboxRelay(db, k, zap.NewNop().Sugar()).drain(ctx)

	if dialed.Load() {
		t.Error("published an event from a broken read")
	}
}
