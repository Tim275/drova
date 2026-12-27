package main

import pb "drova/shared/proto/driver"

// locationSender streams a driver's position and reopens the stream when it breaks,
// e.g. after a driver-service restart. Without it the driver's heartbeat would expire.
type locationSender struct {
	open   func() (pb.DriverService_StreamLocationClient, error)
	stream pb.DriverService_StreamLocationClient
}

func (l *locationSender) send(update *pb.LocationUpdate) error {
	if l.stream != nil && l.stream.Send(update) == nil {
		return nil
	}
	l.stream = nil
	stream, err := l.open()
	if err != nil {
		return err
	}
	l.stream = stream
	return stream.Send(update)
}

func (l *locationSender) close() {
	if l.stream != nil {
		_ = l.stream.CloseSend()
	}
}
