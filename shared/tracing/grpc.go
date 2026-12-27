package tracing

import (
	"context"
	"runtime/debug"

	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/stats"
	"google.golang.org/grpc/status"
)

// ServerOptions adds tracing and panic recovery; grpc-go ends the process on a handler panic.
func ServerOptions(log *zap.SugaredLogger) []grpc.ServerOption {
	return []grpc.ServerOption{
		grpc.StatsHandler(otelgrpc.NewServerHandler()),
		grpc.ChainUnaryInterceptor(func(ctx context.Context, req any, info *grpc.UnaryServerInfo, next grpc.UnaryHandler) (_ any, err error) {
			defer recoverPanic(&err, log, info.FullMethod)
			return next(ctx, req)
		}),
		grpc.ChainStreamInterceptor(func(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, next grpc.StreamHandler) (err error) {
			defer recoverPanic(&err, log, info.FullMethod)
			return next(srv, ss)
		}),
	}
}

func recoverPanic(err *error, log *zap.SugaredLogger, method string) {
	if r := recover(); r != nil {
		log.Errorw("grpc handler panic", "method", method, "panic", r, "stack", string(debug.Stack()))
		*err = status.Error(codes.Internal, "internal error")
	}
}

func DialOptionsWithTracing() []grpc.DialOption {
	return []grpc.DialOption{
		grpc.WithStatsHandler(otelgrpc.NewClientHandler()),
	}
}

// DriverDialOptionsWithTracing excludes StreamLocation from tracing.
// StreamLocation is a long-lived stream that always ends CANCELLED on driver
// disconnect — every span would be a false error with 25+ min duration.
func DriverDialOptionsWithTracing() []grpc.DialOption {
	return []grpc.DialOption{
		grpc.WithStatsHandler(otelgrpc.NewClientHandler(
			otelgrpc.WithFilter(func(info *stats.RPCTagInfo) bool {
				return info.FullMethodName != "/driver.DriverService/StreamLocation"
			}),
		)),
	}
}
