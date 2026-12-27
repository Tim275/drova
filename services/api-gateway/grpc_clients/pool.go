package grpc_clients

import (
	"context"
	"fmt"
	"os"
	"sync"
	"time"

	pbd "drova/shared/proto/driver"
	pbt "drova/shared/proto/trip"
	pbu "drova/shared/proto/user"
	"drova/shared/tracing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/keepalive"
)

var (
	tripConn   *grpc.ClientConn
	driverConn *grpc.ClientConn
	userConn   *grpc.ClientConn
	once       sync.Once
	initErr    error // persisted so callers after a failed init still see the error

	TripClient   pbt.TripServiceClient
	DriverClient pbd.DriverServiceClient
	UserClient   pbu.UserServiceClient
)

// above the 10s the trip-service gives Mapbox, below the gateway's 30s WriteTimeout
const unaryTimeout = 15 * time.Second

// defaultTimeout bounds unary calls whose caller set no deadline.
func defaultTimeout(d time.Duration) grpc.UnaryClientInterceptor {
	return func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		if _, ok := ctx.Deadline(); !ok {
			var cancel context.CancelFunc
			ctx, cancel = context.WithTimeout(ctx, d)
			defer cancel()
		}
		return invoker(ctx, method, req, reply, cc, opts...)
	}
}

func InitSharedClients() error {
	once.Do(func() {
		opts := []grpc.DialOption{
			grpc.WithTransportCredentials(insecure.NewCredentials()),
			grpc.WithKeepaliveParams(keepalive.ClientParameters{
				Time:                10 * time.Second,
				Timeout:             5 * time.Second,
				PermitWithoutStream: true,
			}),
			grpc.WithDefaultServiceConfig(`{"loadBalancingConfig":[{"round_robin":{}}]}`),
			grpc.WithChainUnaryInterceptor(defaultTimeout(unaryTimeout)),
		}
		traced := append(tracing.DialOptionsWithTracing(), opts...)

		tripURL := os.Getenv("TRIP_SERVICE_URL")
		if tripURL == "" {
			tripURL = "dns:///trip-service:9093"
		}
		tc, err := grpc.NewClient(tripURL, traced...)
		if err != nil {
			initErr = fmt.Errorf("trip service dial: %w", err)
			return
		}
		tripConn = tc
		TripClient = pbt.NewTripServiceClient(tc)

		driverURL := os.Getenv("DRIVER_SERVICE_URL")
		if driverURL == "" {
			driverURL = "dns:///driver-service:9092"
		}
		dc, err := grpc.NewClient(driverURL, append(tracing.DriverDialOptionsWithTracing(), opts...)...)
		if err != nil {
			initErr = fmt.Errorf("driver service dial: %w", err)
			return
		}
		driverConn = dc
		DriverClient = pbd.NewDriverServiceClient(dc)

		userURL := os.Getenv("USER_SERVICE_GRPC_URL")
		if userURL == "" {
			userURL = "dns:///user-service:9091"
		}
		uc, err := grpc.NewClient(userURL, traced...)
		if err != nil {
			initErr = fmt.Errorf("user service dial: %w", err)
			return
		}
		userConn = uc
		UserClient = pbu.NewUserServiceClient(uc)
	})
	return initErr
}

func CloseSharedClients() {
	if tripConn != nil {
		tripConn.Close()
	}
	if driverConn != nil {
		driverConn.Close()
	}
	if userConn != nil {
		userConn.Close()
	}
}
