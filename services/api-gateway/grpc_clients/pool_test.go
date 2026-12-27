package grpc_clients

import (
	"context"
	"testing"
	"time"

	"google.golang.org/grpc"
)

func TestDefaultTimeout(t *testing.T) {
	var got time.Duration
	var has bool
	invoker := func(ctx context.Context, _ string, _, _ any, _ *grpc.ClientConn, _ ...grpc.CallOption) error {
		var dl time.Time
		if dl, has = ctx.Deadline(); has {
			got = time.Until(dl)
		}
		return nil
	}
	call := func(ctx context.Context) {
		t.Helper()
		if err := defaultTimeout(15*time.Second)(ctx, "/x/Y", nil, nil, nil, invoker); err != nil {
			t.Fatal(err)
		}
	}

	call(context.Background())
	if !has || got > 15*time.Second || got < 14*time.Second {
		t.Errorf("no caller deadline: want about 15s, got %v (set=%v)", got, has)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	call(ctx)
	if got > 3*time.Second {
		t.Errorf("caller deadline of 3s was replaced by %v", got)
	}

	long, cancelLong := context.WithTimeout(context.Background(), time.Minute)
	defer cancelLong()
	call(long)
	if got < 50*time.Second {
		t.Errorf("caller deadline of 1m was cut to %v", got)
	}
}
