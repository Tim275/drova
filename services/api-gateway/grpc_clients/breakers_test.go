package grpc_clients

import (
	"testing"

	"github.com/sony/gobreaker"
	"go.uber.org/zap"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestBreaker_OnlyInfrastructureErrorsTrip(t *testing.T) {
	cb := newBreaker("test", zap.NewNop().Sugar())
	fail := func(code codes.Code) {
		for range 20 {
			_, _ = cb.Execute(func() (interface{}, error) { return nil, status.Error(code, "x") })
		}
	}

	for _, code := range []codes.Code{codes.InvalidArgument, codes.Internal, codes.ResourceExhausted} {
		fail(code)
		if cb.State() != gobreaker.StateClosed {
			t.Fatalf("%v opened the breaker", code)
		}
	}
	fail(codes.Unavailable)
	if cb.State() != gobreaker.StateOpen {
		t.Fatalf("outage did not open the breaker: %v", cb.State())
	}
}
