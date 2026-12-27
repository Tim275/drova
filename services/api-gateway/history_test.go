package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"drova/services/api-gateway/grpc_clients"
	pbt "drova/shared/proto/trip"

	"go.uber.org/zap"
	"google.golang.org/grpc"
)

type emptyTrips struct{ pbt.TripServiceClient }

func (emptyTrips) GetTripsByUser(context.Context, *pbt.GetTripsRequest, ...grpc.CallOption) (*pbt.TripsResponse, error) {
	return &pbt.TripsResponse{}, nil
}

func (emptyTrips) GetTripsByDriver(context.Context, *pbt.GetTripsRequest, ...grpc.CallOption) (*pbt.DriverTripsResponse, error) {
	return &pbt.DriverTripsResponse{}, nil
}

func TestHistory_EmptyIsAList(t *testing.T) {
	prevClient, prevBreaker := grpc_clients.TripClient, grpc_clients.TripBreaker
	t.Cleanup(func() { grpc_clients.TripClient, grpc_clients.TripBreaker = prevClient, prevBreaker })
	grpc_clients.InitBreakers(zap.NewNop().Sugar())
	grpc_clients.TripClient = emptyTrips{}

	for name, handler := range map[string]http.HandlerFunc{"rider": handleTripHistory, "driver": handleDriverHistory} {
		r := httptest.NewRequest(http.MethodGet, "/", nil)
		r = r.WithContext(context.WithValue(r.Context(), claimsKey, &gatewayClaims{UserID: 1}))
		w := httptest.NewRecorder()
		handler(w, r)
		if got := strings.TrimSpace(w.Body.String()); w.Code != http.StatusOK || got != "[]" {
			t.Errorf("%s: %d %s, want 200 []", name, w.Code, got)
		}
	}
}
