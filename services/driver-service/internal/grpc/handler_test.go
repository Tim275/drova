package grpc

import (
	"context"
	"testing"

	"drova/services/driver-service/internal/events"
	"drova/services/driver-service/internal/service"
	pb "drova/shared/proto/driver"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"go.uber.org/zap"
)

type noopStore struct{}

func (noopStore) Upsert(context.Context, *pb.Driver) error { return nil }

// A reconnect during a trip must not free the driver for a second one.
func TestRegisterDriver_BusyStateOnReconnect(t *testing.T) {
	tests := []struct {
		name     string
		accepted string // driver who accepted trip-1
		wantBusy string
	}{
		{"driver is on the trip", "8", "trip-1"},
		{"offer lost in a restart", "", ""},
		{"trip went to someone else", "9", ""},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			mr := miniredis.RunT(t)
			rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
			defer rdb.Close()
			log := zap.NewNop().Sugar()
			svc := service.NewService(noopStore{}, rdb, log)
			h := &driverGrpcHandler{service: svc, consumer: events.NewTripConsumer(nil, svc, rdb, log, nil), log: log}

			svc.SetBusy(context.Background(), "8", "trip-1")
			if tc.accepted != "" {
				rdb.Set(context.Background(), "drv:accepted:trip-1", tc.accepted, 0)
			}

			resp, err := h.RegisterDriver(context.Background(), &pb.RegisterDriverRequest{DriverID: "8", PackageSlug: "sedan"})
			if err != nil {
				t.Fatal(err)
			}
			if got := svc.GetBusyTripID(context.Background(), "8"); got != tc.wantBusy || resp.GetBusyWithTripId() != tc.wantBusy {
				t.Errorf("busy with %q, response %q, want %q", got, resp.GetBusyWithTripId(), tc.wantBusy)
			}
		})
	}
}
