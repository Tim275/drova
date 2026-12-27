package events

import (
	"context"
	"errors"
	"io"
	"testing"

	"drova/services/trip-service/internal/domain"
	"drova/shared/messaging"
	pbd "drova/shared/proto/driver"

	"go.uber.org/zap"
)

type takenTripService struct {
	domain.TripService
	trip *domain.TripModel
}

func (s takenTripService) UpdateTrip(_ context.Context, _, _ string, _ *pbd.Driver) error {
	return errors.New("invalid transition")
}

func (s takenTripService) GetTripByID(_ context.Context, _ string) (*domain.TripModel, error) {
	return s.trip, nil
}

// The driver_assigned publish failed after the trip was marked accepted.
func TestHandleTripAccepted_Redelivery_Republishes(t *testing.T) {
	k := messaging.NewKafka([]string{"127.0.0.1:1"})
	k.Close() // every publish fails with io.ErrClosedPipe
	svc := takenTripService{trip: &domain.TripModel{Status: "accepted", DriverID: "drv-1"}}
	c := NewDriverConsumer(k, svc, zap.NewNop().Sugar())
	data := messaging.DriverTripResponseData{TripID: "t1", RiderID: "u1", Driver: messaging.DriverInfo{ID: "drv-1"}}

	// the retry waits a minute, the driver may have tapped "I'm here" or "Start" by then
	for _, status := range []string{"accepted", "driver_arrived", "in_progress"} {
		svc.trip.Status = status
		if err := c.handleTripAccepted(context.Background(), data); !errors.Is(err, io.ErrClosedPipe) {
			t.Fatalf("%s: want a publish attempt, got: %v", status, err)
		}
	}

	svc.trip.Status = "completed"
	if err := c.handleTripAccepted(context.Background(), data); err == nil || errors.Is(err, io.ErrClosedPipe) {
		t.Fatalf("a finished trip must not be announced, got: %v", err)
	}

	svc.trip.Status = "accepted"
	data.Driver.ID = "drv-2"
	if err := c.handleTripAccepted(context.Background(), data); err == nil || errors.Is(err, io.ErrClosedPipe) {
		t.Fatalf("another driver must not be announced, got: %v", err)
	}
}
