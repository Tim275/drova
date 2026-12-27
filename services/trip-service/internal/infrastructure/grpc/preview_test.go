package grpc

import (
	"context"
	"math"
	"testing"

	pb "drova/shared/proto/trip"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// The service is nil: a request that got past the check would panic.
func TestPreviewTrip_RejectsPointsOffTheGlobe(t *testing.T) {
	ok := &pb.Coordinate{Latitude: 52.52, Longitude: 13.4}
	for name, req := range map[string]*pb.PreviewTripRequest{
		"no points":      {},
		"no end":         {StartLocation: ok},
		"latitude 91":    {StartLocation: &pb.Coordinate{Latitude: 91, Longitude: 13.4}, EndLocation: ok},
		"latitude -91":   {StartLocation: &pb.Coordinate{Latitude: -91, Longitude: 13.4}, EndLocation: ok},
		"longitude 181":  {StartLocation: ok, EndLocation: &pb.Coordinate{Latitude: 52.52, Longitude: 181}},
		"longitude -181": {StartLocation: ok, EndLocation: &pb.Coordinate{Latitude: 52.52, Longitude: -181}},
		"NaN":            {StartLocation: &pb.Coordinate{Latitude: math.NaN(), Longitude: 13.4}, EndLocation: ok},
	} {
		_, err := (&gRPCHandler{}).PreviewTrip(context.Background(), req)
		if status.Code(err) != codes.InvalidArgument {
			t.Errorf("%s: want InvalidArgument, got %v", name, err)
		}
	}
	if !onGlobe(ok) || !onGlobe(&pb.Coordinate{Latitude: -90, Longitude: 180}) {
		t.Error("valid points were rejected")
	}
}
