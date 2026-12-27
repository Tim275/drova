package grpc

import (
	"context"
	"net"
	"regexp"
	"strings"
	"testing"

	"drova/services/trip-service/internal/infrastructure/repository"
	"drova/services/trip-service/internal/service"
	pb "drova/shared/proto/trip"

	"github.com/jackc/pgx/v5/pgproto3"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// fakePostgres records every query and reports that no row matched.
func fakePostgres(t *testing.T) (string, <-chan string) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	queries := make(chan string, 8)
	go func() {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		be := pgproto3.NewBackend(conn, conn)
		if _, err := be.ReceiveStartupMessage(); err != nil {
			return
		}
		be.Send(&pgproto3.AuthenticationOk{})
		be.Send(&pgproto3.ParameterStatus{Name: "standard_conforming_strings", Value: "on"})
		be.Send(&pgproto3.ParameterStatus{Name: "client_encoding", Value: "UTF8"})
		be.Send(&pgproto3.ReadyForQuery{TxStatus: 'I'})
		for be.Flush() == nil {
			msg, err := be.Receive()
			if err != nil {
				return
			}
			q, ok := msg.(*pgproto3.Query)
			if !ok {
				return
			}
			queries <- q.String
			be.Send(&pgproto3.CommandComplete{CommandTag: []byte("UPDATE 0")})
			be.Send(&pgproto3.ReadyForQuery{TxStatus: 'I'})
		}
	}()
	return "postgres://u@" + ln.Addr().String() + "/db?sslmode=disable&default_query_exec_mode=simple_protocol", queries
}

func TestCancelTrip_BoundToCaller(t *testing.T) {
	dsn, queries := fakePostgres(t)
	db, err := pgxpool.New(context.Background(), dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(db.Close)
	h := &gRPCHandler{service: service.NewService(repository.NewPostgresRepository(db), nil, nil, nil)}
	req := &pb.CancelTripRequest{TripID: "trip-1"}

	if _, err := h.CancelTrip(context.Background(), req); status.Code(err) != codes.Unauthenticated {
		t.Fatalf("without user-id: want Unauthenticated, got %v", err)
	}

	ctx := metadata.NewIncomingContext(context.Background(), metadata.Pairs("user-id", "42"))
	if _, err := h.CancelTrip(ctx, req); status.Code(err) != codes.NotFound {
		t.Fatalf("no matching row: want NotFound, got %v", err)
	}
	q := <-queries
	if !regexp.MustCompile(`\(user_id=\s*'42'\s*OR driver_id=\s*'42'\s*\)`).MatchString(q) {
		t.Errorf("UPDATE is not restricted to the caller:\n%s", q)
	}
	// the Kafka consumer repeats the cancel, so a cancelled trip must still match
	if !strings.Contains(q, "status='cancelled' OR status = ANY") {
		t.Errorf("repeated cancel no longer matches:\n%s", q)
	}
}

func TestTripErrors_StatusCodes(t *testing.T) {
	handler := func(t *testing.T, dbDown bool) *gRPCHandler {
		dsn, _ := fakePostgres(t)
		db, err := pgxpool.New(context.Background(), dsn)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(db.Close)
		if dbDown {
			db.Close()
		}
		return &gRPCHandler{service: service.NewService(repository.NewPostgresRepository(db), nil, nil, nil)}
	}
	start := func(h *gRPCHandler) error {
		_, err := h.CreateTrip(context.Background(), &pb.CreateTripRequest{RideFareID: "f1", UserID: "42"})
		return err
	}
	rate := func(rating int32) func(*gRPCHandler) error {
		return func(h *gRPCHandler) error {
			_, err := h.RateTrip(context.Background(), &pb.RateTripRequest{TripID: "t1", Rating: rating})
			return err
		}
	}
	tests := []struct {
		name   string
		dbDown bool
		call   func(*gRPCHandler) error
		want   codes.Code
	}{
		{"start: unknown fare", false, start, codes.NotFound},
		{"start: database down", true, start, codes.Internal},
		{"rate: unknown trip", false, rate(5), codes.NotFound},
		{"rate: invalid rating", false, rate(9), codes.InvalidArgument},
		{"rate: database down", true, rate(5), codes.Internal},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if err := tt.call(handler(t, tt.dbDown)); status.Code(err) != tt.want {
				t.Errorf("want %v, got %v", tt.want, err)
			}
		})
	}
}
