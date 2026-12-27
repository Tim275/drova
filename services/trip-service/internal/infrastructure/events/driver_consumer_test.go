package events

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"testing"

	"drova/services/trip-service/internal/domain"
	tripTypes "drova/services/trip-service/pkg/types"
	"drova/shared/contracts"
	"drova/shared/messaging"
	pbd "drova/shared/proto/driver"

	"go.uber.org/zap"
)

type fakeTrips struct {
	domain.TripService
	trip        *domain.TripModel
	updateErr   error
	updated     []string
	cancelledBy []string
}

func (f *fakeTrips) GetTripByID(context.Context, string) (*domain.TripModel, error) {
	return f.trip, nil
}

func (f *fakeTrips) UpdateTrip(_ context.Context, _, status string, _ *pbd.Driver) error {
	f.updated = append(f.updated, status)
	return f.updateErr
}

func (f *fakeTrips) CancelTrip(_ context.Context, _, userID string) error {
	f.cancelledBy = append(f.cancelledBy, userID)
	return nil
}

func envelope(t *testing.T, msgType string, data any) []byte {
	t.Helper()
	raw, err := json.Marshal(data)
	if err != nil {
		t.Fatal(err)
	}
	payload, err := json.Marshal(messaging.KafkaMessage{Type: msgType, Data: raw})
	if err != nil {
		t.Fatal(err)
	}
	return payload
}

// kafka is nil, so any publish panics
func newTestConsumer(f *fakeTrips) *DriverConsumer {
	return NewDriverConsumer(nil, f, zap.NewNop().Sugar())
}

func TestHandleTripCancelled_UsesSenderID(t *testing.T) {
	ev := messaging.TripCancelledEvent{TripID: "trip-1", RiderID: "5", DriverID: "8"}
	tests := []struct{ msgType, want string }{
		{contracts.TripEventCancelled, "5"},
		{contracts.TripEventCancelledByDriver, "8"},
	}
	for _, tc := range tests {
		t.Run(tc.msgType, func(t *testing.T) {
			f := &fakeTrips{}
			if err := newTestConsumer(f).handleTripCancelled(context.Background(), envelope(t, tc.msgType, ev)); err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(f.cancelledBy, []string{tc.want}) {
				t.Errorf("cancel as %v, want %s", f.cancelledBy, tc.want)
			}
		})
	}
}

func TestDriverStatus_OnlyAssignedDriver(t *testing.T) {
	tests := []struct {
		name     string
		driverID string
		handler  func(*DriverConsumer) func(context.Context, []byte) error
		want     []string
	}{
		{"foreign arrived", "7", func(c *DriverConsumer) func(context.Context, []byte) error {
			return c.handleStatusUpdate("driver_arrived")
		}, nil},
		{"foreign start", "7", func(c *DriverConsumer) func(context.Context, []byte) error {
			return c.handleStatusUpdate("in_progress")
		}, nil},
		{"foreign end", "7", func(c *DriverConsumer) func(context.Context, []byte) error { return c.handleTripCompleted }, nil},
		{"assigned start", "8", func(c *DriverConsumer) func(context.Context, []byte) error {
			return c.handleStatusUpdate("in_progress")
		}, []string{"in_progress"}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			f := &fakeTrips{trip: &domain.TripModel{
				ID: "trip-1", UserID: "5", DriverID: "8", Fare: &domain.RideFareModel{TotalPriceInCents: 1000},
			}}
			defer func() {
				if r := recover(); r != nil {
					t.Fatalf("published for driver %s: %v", tc.driverID, r)
				}
			}()
			ev := messaging.TripStatusEvent{TripID: "trip-1", RiderID: "99", DriverID: tc.driverID}
			if err := tc.handler(newTestConsumer(f))(context.Background(), envelope(t, "status", ev)); err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(f.updated, tc.want) {
				t.Errorf("updates %v, want %v", f.updated, tc.want)
			}
		})
	}
}

func TestHandleTripCompleted_BillsOnlyCompletedTrips(t *testing.T) {
	tests := []struct {
		status    string
		updateErr error
		updates   []string
		billed    bool
	}{
		{"in_progress", nil, []string{"completed"}, true},
		{"completed", nil, nil, true},                                                   // redelivery after a failed publish
		{"accepted", nil, []string{"driver_arrived", "in_progress", "completed"}, true}, // arrived and start got lost
		{"in_progress", errors.New("db down"), []string{"completed"}, false},
		{"searching", nil, nil, false},
		{"cancelled", nil, nil, false},
		{"paid", nil, nil, false},
	}
	for _, tc := range tests {
		t.Run(tc.status, func(t *testing.T) {
			f := &fakeTrips{updateErr: tc.updateErr, trip: &domain.TripModel{
				ID: "trip-1", UserID: "5", DriverID: "8", Status: tc.status, Fare: &domain.RideFareModel{TotalPriceInCents: 1000},
			}}
			ev := messaging.TripStatusEvent{TripID: "trip-1", RiderID: "5", DriverID: "8"}
			billed := false
			err := func() error {
				defer func() { billed = recover() != nil }()
				return newTestConsumer(f).handleTripCompleted(context.Background(), envelope(t, "status", ev))
			}()
			if !errors.Is(err, tc.updateErr) {
				t.Errorf("err %v, want %v", err, tc.updateErr)
			}
			if billed != tc.billed || !slices.Equal(f.updated, tc.updates) {
				t.Errorf("billed %v updates %v, want %v %v", billed, f.updated, tc.billed, tc.updates)
			}
		})
	}
}

func TestBilledAmount(t *testing.T) {
	// 2 km by road around a corner, about 1.4 km as the crow flies
	var route tripTypes.MapboxRouteResponse
	if err := json.Unmarshal([]byte(`{"routes":[{"distance":2000,"geometry":{"coordinates":[[6.700,51.200],[6.700,51.209],[6.7144,51.209]]}}]}`), &route); err != nil {
		t.Fatal(err)
	}
	fare := &domain.RideFareModel{TotalPriceInCents: 1000, Route: &route}
	tests := []struct {
		name     string
		lat, lng float64
		want     int64
	}{
		{"at the destination", 51.209, 6.7144, 1000},
		{"half way", 51.2045, 6.7072, 500},
		{"next to the pickup", 51.2001, 6.700, 100},
		{"no position", 0, 0, 1000},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := billedAmount(fare, tc.lat, tc.lng); got < tc.want-1 || got > tc.want+1 {
				t.Errorf("amount %d, want %d", got, tc.want)
			}
		})
	}
}

func TestHandleTripDeclined_OnlyWhileSearching(t *testing.T) {
	var route tripTypes.MapboxRouteResponse
	if err := json.Unmarshal([]byte(`{"routes":[{"geometry":{"coordinates":[[6.7,51.2],[6.8,51.3]]}}]}`), &route); err != nil {
		t.Fatal(err)
	}
	for _, status := range []string{"accepted", "in_progress", "completed", "cancelled"} {
		t.Run(status, func(t *testing.T) {
			f := &fakeTrips{trip: &domain.TripModel{ID: "trip-1", Status: status, Fare: &domain.RideFareModel{Route: &route}}}
			defer func() {
				if r := recover(); r != nil {
					t.Fatalf("new driver search published: %v", r)
				}
			}()
			err := newTestConsumer(f).handleTripDeclined(context.Background(), messaging.DriverTripResponseData{TripID: "trip-1"})
			if err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestHandleStatusUpdate_RedeliveryIsNoop(t *testing.T) {
	f := &fakeTrips{trip: &domain.TripModel{ID: "trip-1", UserID: "5", DriverID: "8", Status: "in_progress"}}
	ev := messaging.TripStatusEvent{TripID: "trip-1", DriverID: "8"}
	if err := newTestConsumer(f).handleStatusUpdate("in_progress")(context.Background(), envelope(t, "status", ev)); err != nil {
		t.Fatal(err)
	}
	if len(f.updated) != 0 {
		t.Errorf("updates %v, want none", f.updated)
	}
}

func TestDriverAssigned_GoesToTheTripsRider(t *testing.T) {
	trip := &domain.TripModel{UserID: "7"}
	data := messaging.DriverTripResponseData{TripID: "t1", RiderID: "99", Driver: messaging.DriverInfo{ID: "8"}}

	payload, err := driverAssigned(trip, data)
	if err != nil {
		t.Fatal(err)
	}
	var msg messaging.KafkaMessage
	if err := json.Unmarshal(payload, &msg); err != nil {
		t.Fatal(err)
	}
	if msg.OwnerID != "7" {
		t.Fatalf("driver_assigned goes to %q, want the trip's rider", msg.OwnerID)
	}
}
