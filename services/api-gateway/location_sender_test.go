package main

import (
	"context"
	"net"
	"testing"
	"time"

	pb "drova/shared/proto/driver"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

type locationServer struct {
	pb.UnimplementedDriverServiceServer
	got chan string
}

func (s *locationServer) StreamLocation(stream grpc.ClientStreamingServer[pb.LocationUpdate, pb.StreamLocationResponse]) error {
	for {
		update, err := stream.Recv()
		if err != nil {
			return err
		}
		s.got <- update.GetDriverId()
	}
}

func TestLocationSender_SurvivesServerRestart(t *testing.T) {
	start := func(addr string) (*grpc.Server, *locationServer, string) {
		lis, err := net.Listen("tcp", addr)
		if err != nil {
			t.Fatal(err)
		}
		srv, impl := grpc.NewServer(), &locationServer{got: make(chan string, 100)}
		pb.RegisterDriverServiceServer(srv, impl)
		go srv.Serve(lis) //nolint:errcheck
		return srv, impl, lis.Addr().String()
	}

	old, impl, addr := start("127.0.0.1:0")
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	sender := locationSender{open: func() (pb.DriverService_StreamLocationClient, error) {
		return pb.NewDriverServiceClient(conn).StreamLocation(ctx)
	}}
	defer sender.close()

	arrives := func(s *locationServer) bool {
		for range 50 {
			_ = sender.send(&pb.LocationUpdate{DriverId: "8"})
			select {
			case <-s.got:
				return true
			case <-time.After(100 * time.Millisecond):
			}
		}
		return false
	}
	if !arrives(impl) {
		t.Fatal("no update before the restart")
	}
	old.Stop()
	restarted, impl, _ := start(addr)
	defer restarted.Stop()
	if !arrives(impl) {
		t.Fatal("no update after the restart")
	}
}
