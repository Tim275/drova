package events

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"drova/services/driver-service/internal/domain"
	"drova/shared/messaging"
	pb "drova/shared/proto/driver"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"go.uber.org/zap"
)

type mockDriverSvc struct {
	clearBusyCalled bool
	clearBusyID     string
}

func (m *mockDriverSvc) FindAvailableDrivers(_ context.Context, _ string, _, _ float64, _ []string) []*pb.Driver {
	return nil
}
func (m *mockDriverSvc) SetBusy(_ context.Context, _, _ string) {}
func (m *mockDriverSvc) ClearBusy(_ context.Context, driverID, _ string) {
	m.clearBusyCalled = true
	m.clearBusyID = driverID
}

func newTestConsumer(svc domain.DriverServicer) *TripConsumer {
	return NewTripConsumer(nil, svc, nil, zap.NewNop().Sugar(), nil)
}

func testEvent(tripID string) messaging.TripCreatedEvent {
	return messaging.TripCreatedEvent{TripID: tripID, UserID: "u1", PackageSlug: "economy"}
}

// Context cancelled before the timer fires → function returns immediately.
// Pending entry must NOT be deleted (cancel path leaves cleanup to the caller).
func TestStartResponseTimer_CancelPath(t *testing.T) {
	c := newTestConsumer(&mockDriverSvc{})
	event := testEvent("trip-cancel")

	ctx, cancel := context.WithCancel(context.Background())
	pi := pendingInfo{event: event, driverID: "drv-1", cancel: cancel}
	c.pending.Store(event.TripID, pi)

	done := make(chan struct{})
	go func() {
		c.startResponseTimer(ctx, event.TripID, "drv-1", event)
		close(done)
	}()

	cancel()

	select {
	case <-done:
	case <-time.After(500 * time.Millisecond):
		t.Fatal("startResponseTimer did not exit after context cancel")
	}

	if _, ok := c.pending.Load(event.TripID); !ok {
		t.Error("cancel path must not delete the pending entry — caller owns cleanup")
	}
}

// Timer fires (overridden to 30ms) → ClearBusy must be called for the driver.
// kafka.PublishMessage will panic on nil receiver; we recover and still verify ClearBusy.
func TestStartResponseTimer_Timeout_ClearsBusy(t *testing.T) {
	responseTimeout = 30 * time.Millisecond
	defer func() { responseTimeout = 15 * time.Second }()

	svc := &mockDriverSvc{}
	c := newTestConsumer(svc)
	event := testEvent("trip-timeout")

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	pi := pendingInfo{event: event, driverID: "drv-2", cancel: cancel}
	c.pending.Store(event.TripID, pi)

	done := make(chan struct{})
	go func() {
		defer func() { recover(); close(done) }() //nolint:errcheck // nil kafka panics; we only care about ClearBusy
		c.startResponseTimer(ctx, event.TripID, "drv-2", event)
	}()

	select {
	case <-done:
	case <-time.After(500 * time.Millisecond):
		t.Fatal("timer did not fire within 500ms")
	}

	if !svc.clearBusyCalled {
		t.Error("ClearBusy must be called when driver times out")
	}
	if svc.clearBusyID != "drv-2" {
		t.Errorf("ClearBusy called with wrong driver: %s", svc.clearBusyID)
	}
}

// ExtendTimerForDriver returns false and does not modify state when the trip has no pending entry.
func TestExtendTimerForDriver_NotFound(t *testing.T) {
	c := newTestConsumer(&mockDriverSvc{})

	if c.ExtendTimerForDriver(context.Background(), "nonexistent-trip", "drv-1") {
		t.Error("must return false when no pending entry exists")
	}
}

// ExtendTimerForDriver returns false and restores the original entry when the
// driver ID does not match — another driver owns this pending slot.
func TestExtendTimerForDriver_WrongDriver(t *testing.T) {
	c := newTestConsumer(&mockDriverSvc{})
	event := testEvent("trip-wrong-drv")

	cancelCalled := false
	pi := pendingInfo{
		event:    event,
		driverID: "drv-correct",
		cancel:   func() { cancelCalled = true },
	}
	c.pending.Store(event.TripID, pi)

	result := c.ExtendTimerForDriver(context.Background(), event.TripID, "drv-WRONG")

	if result {
		t.Error("must return false for wrong driver ID")
	}
	if cancelCalled {
		t.Error("must not cancel the timer of a different driver")
	}

	val, ok := c.pending.Load(event.TripID)
	if !ok {
		t.Fatal("pending entry must be restored when driver ID does not match")
	}
	restored := val.(pendingInfo)
	if restored.driverID != "drv-correct" {
		t.Errorf("restored entry has wrong driverID: %q", restored.driverID)
	}
}

// newFailingPublishConsumer has a real (mini) Redis and a Kafka client whose publishes all fail.
func newFailingPublishConsumer(t *testing.T, svc domain.DriverServicer) (*TripConsumer, *miniredis.Miniredis) {
	t.Helper()
	k := messaging.NewKafka([]string{"127.0.0.1:1"})
	k.Close()
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	return NewTripConsumer(k, svc, rdb, zap.NewNop().Sugar(), nil), mr
}

// Timer fires but the re-dispatch cannot be published → the trip goes to the waiting queue.
func TestStartResponseTimer_PublishFails_QueuesTrip(t *testing.T) {
	responseTimeout = 10 * time.Millisecond
	defer func() { responseTimeout = 15 * time.Second }()

	c, mr := newFailingPublishConsumer(t, &mockDriverSvc{})
	event := testEvent("trip-requeue")
	c.pending.Store(event.TripID, pendingInfo{event: event, driverID: "drv-1", cancel: func() {}})

	c.startResponseTimer(context.Background(), event.TripID, "drv-1", event)

	if !mr.Exists("drv:waiting:" + event.TripID) {
		t.Fatal("trip must be queued when the retry publish fails")
	}
}

type signalDriverSvc struct {
	mockDriverSvc
	cleared chan string
}

func (s *signalDriverSvc) ClearBusy(_ context.Context, driverID, _ string) { s.cleared <- driverID }

// The reconnect passes the RegisterDriver request context, which ends right after the call.
func TestExtendTimerForDriver_TimerOutlivesRequestContext(t *testing.T) {
	responseTimeout = 30 * time.Millisecond
	defer func() { responseTimeout = 15 * time.Second }()

	svc := &signalDriverSvc{cleared: make(chan string, 1)}
	c, _ := newFailingPublishConsumer(t, svc)
	event := testEvent("trip-reconnect")
	c.pending.Store(event.TripID, pendingInfo{event: event, driverID: "drv-1", cancel: func() {}})

	ctx, cancel := context.WithCancel(context.Background())
	if !c.ExtendTimerForDriver(ctx, event.TripID, "drv-1") {
		t.Fatal("expected the timer to be extended")
	}
	cancel()

	select {
	case <-svc.cleared:
	case <-time.After(time.Second):
		t.Fatal("driver stays busy: the extended timer died with the request context")
	}
}

func responsePayload(t *testing.T, msgType, tripID, driverID string) []byte {
	t.Helper()
	data, err := json.Marshal(messaging.DriverTripResponseData{TripID: tripID, Driver: messaging.DriverInfo{ID: driverID}})
	if err != nil {
		t.Fatal(err)
	}
	payload, err := json.Marshal(messaging.KafkaMessage{Type: msgType, Data: data})
	if err != nil {
		t.Fatal(err)
	}
	return payload
}

// A queued trip that a driver accepts must leave the queue, or the next free driver gets it too.
func TestHandleDriverResponse_AcceptLeavesTheQueue(t *testing.T) {
	c, mr := newFailingPublishConsumer(t, &mockDriverSvc{})
	event := testEvent("trip-queued")
	c.waitingStore(context.Background(), event)

	if err := c.handleDriverResponse(context.Background(), responsePayload(t, "driver.cmd.trip_accept", event.TripID, "drv-1")); err != nil {
		t.Fatal(err)
	}

	if mr.Exists("drv:waiting:" + event.TripID) {
		t.Fatal("accepted trip is still queued")
	}
	if !c.DrivesTrip(context.Background(), event.TripID, "drv-1") || c.DrivesTrip(context.Background(), event.TripID, "drv-2") {
		t.Fatal("the trip must belong to drv-1 only")
	}
}

// The trip is queued and offered at the same time: a freed driver must not get a second offer.
func TestTryMatchWaiting_SkipsTripWithOpenOffer(t *testing.T) {
	svc := &searchCountingSvc{}
	c, _ := newFailingPublishConsumer(t, svc)
	event := testEvent("trip-offered")
	c.waitingStore(context.Background(), event)
	c.pending.Store(event.TripID, pendingInfo{event: event, driverID: "drv-1", cancel: func() {}})

	c.TryMatchWaiting(context.Background(), event.PackageSlug, 0, 0)

	if svc.searches != 0 {
		t.Fatal("looked for a second driver while the first offer is open")
	}
}

type searchCountingSvc struct {
	mockDriverSvc
	searches int
}

func (s *searchCountingSvc) FindAvailableDrivers(context.Context, string, float64, float64, []string) []*pb.Driver {
	s.searches++
	return nil
}

// A second offer replaced this driver's pending entry: their own timeout still has to free them.
func TestStartResponseTimer_ReplacedOffer_ClearsBusy(t *testing.T) {
	responseTimeout = 10 * time.Millisecond
	defer func() { responseTimeout = 15 * time.Second }()

	svc := &mockDriverSvc{}
	c := newTestConsumer(svc)
	event := testEvent("trip-two-offers")
	c.pending.Store(event.TripID, pendingInfo{event: event, driverID: "drv-2", cancel: func() {}})

	c.startResponseTimer(context.Background(), event.TripID, "drv-1", event)

	if svc.clearBusyID != "drv-1" {
		t.Fatalf("first driver stays busy, ClearBusy got %q", svc.clearBusyID)
	}
	if val, ok := c.pending.Load(event.TripID); !ok || val.(pendingInfo).driverID != "drv-2" {
		t.Fatal("the second driver's offer must stay pending")
	}
}
