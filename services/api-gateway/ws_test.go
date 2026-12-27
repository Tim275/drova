package main

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"drova/services/api-gateway/grpc_clients"
	"drova/shared/contracts"
	"drova/shared/messaging"
	pbd "drova/shared/proto/driver"
	pbt "drova/shared/proto/trip"

	"github.com/alicebob/miniredis/v2"
	"github.com/gorilla/websocket"
	"github.com/redis/go-redis/v9"
	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type fakeTripClient struct {
	pbt.TripServiceClient
	cancelErr error
	calls     chan string // "userID tripID"
}

func (f *fakeTripClient) CancelTrip(ctx context.Context, req *pbt.CancelTripRequest, _ ...grpc.CallOption) (*pbt.CancelTripResponse, error) {
	md, _ := metadata.FromOutgoingContext(ctx)
	f.calls <- strings.Join(md.Get("user-id"), ",") + " " + req.GetTripID()
	return &pbt.CancelTripResponse{}, f.cancelErr
}

type fakeDriverClient struct{ pbd.DriverServiceClient }

func (fakeDriverClient) RegisterDriver(_ context.Context, req *pbd.RegisterDriverRequest, _ ...grpc.CallOption) (*pbd.RegisterDriverResponse, error) {
	return &pbd.RegisterDriverResponse{Driver: &pbd.Driver{Id: req.GetDriverID()}}, nil
}

func (fakeDriverClient) UnregisterDriver(context.Context, *pbd.RegisterDriverRequest, ...grpc.CallOption) (*pbd.RegisterDriverResponse, error) {
	return &pbd.RegisterDriverResponse{}, nil
}

func (fakeDriverClient) StreamLocation(context.Context, ...grpc.CallOption) (pbd.DriverService_StreamLocationClient, error) {
	return nil, errors.New("no stream in tests")
}

// setupWS leaves kafkaClient nil: a publish panics and drops the socket.
func setupWS(t *testing.T, trips *fakeTripClient) *miniredis.Miniredis {
	t.Helper()
	appLog = zap.NewNop().Sugar()
	jwtSecret = testSecret
	grpc_clients.InitBreakers(appLog)
	grpc_clients.TripClient = trips
	grpc_clients.DriverClient = fakeDriverClient{}
	mr := miniredis.RunT(t)
	gatewayRdb = redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() {
		_ = gatewayRdb.Close()
		gatewayRdb = nil
	})
	return mr
}

// waitSubs keeps the socket's subscriber goroutine from outliving the test's globals.
func waitSubs(t *testing.T, mr *miniredis.Miniredis, channel string, want int) {
	t.Helper()
	for deadline := time.Now().Add(3 * time.Second); mr.PubSubNumSub(channel)[channel] != want; {
		if time.Now().After(deadline) {
			t.Fatalf("%s: never reached %d subscribers", channel, want)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// dialWS connects user 7 as rider or driver.
func dialWS(t *testing.T, mr *miniredis.Miniredis, role string) *websocket.Conn {
	t.Helper()
	handler := handleRidersWebSocket
	if role == "driver" {
		handler = handleDriversWebSocket
	}
	var wg sync.WaitGroup
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		wg.Add(1)
		defer wg.Done()
		handler(w, r)
	}))
	token := makeTestToken(t, testSecret, 7, time.Hour, func(c *gatewayClaims) { c.Role = role })
	url := "ws" + strings.TrimPrefix(srv.URL, "http") + "/?userID=7&packageSlug=economy&token=" + token
	conn, _, err := websocket.DefaultDialer.Dial(url, nil)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	channel := "ws:" + role + ":7"
	t.Cleanup(func() {
		_ = conn.Close()
		wg.Wait()
		waitSubs(t, mr, channel, 0)
		srv.Close()
	})
	if role == "driver" {
		if got := readType(t, conn); got != contracts.DriverCmdRegister {
			t.Fatalf("want register message, got %q", got)
		}
	}
	waitSubs(t, mr, channel, 1)
	return conn
}

func readType(t *testing.T, conn *websocket.Conn) string {
	t.Helper()
	_ = conn.SetReadDeadline(time.Now().Add(3 * time.Second))
	var msg contracts.WSMessage
	if err := conn.ReadJSON(&msg); err != nil {
		t.Fatalf("no reply, event was published or socket dropped: %v", err)
	}
	return msg.Type
}

func send(t *testing.T, conn *websocket.Conn, msgType string, data map[string]any) {
	t.Helper()
	if err := conn.WriteJSON(contracts.WSMessage{Type: msgType, Data: data}); err != nil {
		t.Fatalf("send %s: %v", msgType, err)
	}
}

func notify(t *testing.T, msgType, ownerID string, data any) {
	t.Helper()
	raw, err := json.Marshal(data)
	if err != nil {
		t.Fatal(err)
	}
	payload, err := json.Marshal(messaging.KafkaMessage{Type: msgType, OwnerID: ownerID, Data: raw})
	if err != nil {
		t.Fatal(err)
	}
	if err := handleNotification(context.Background(), payload); err != nil {
		t.Fatal(err)
	}
}

func TestWSCancel_RejectedCancelIsNotPublished(t *testing.T) {
	tests := []struct{ role, cmd string }{
		{"rider", contracts.TripCmdCancel},
		{"driver", contracts.DriverCmdTripCancel},
	}
	for _, tc := range tests {
		t.Run(tc.role, func(t *testing.T) {
			trips := &fakeTripClient{cancelErr: status.Error(codes.NotFound, "not yours"), calls: make(chan string, 1)}
			mr := setupWS(t, trips)
			conn := dialWS(t, mr, tc.role)

			send(t, conn, tc.cmd, map[string]any{"trip_id": "trip-1"})

			if got := readType(t, conn); got != contracts.WSEventError {
				t.Fatalf("want error message, got %q", got)
			}
			if got := <-trips.calls; got != "7 trip-1" {
				t.Errorf("CancelTrip called with %q, want user 7 and trip-1", got)
			}
		})
	}
}

func TestWSDriver_ForeignOfferRejected(t *testing.T) {
	mr := setupWS(t, &fakeTripClient{calls: make(chan string, 8)})
	notify(t, messaging.TopicDriverTripRequest, "8", messaging.TripCreatedEvent{TripID: "trip-1", UserID: "5"})

	if rider, ok := driverTripRider(context.Background(), "trip-1", "8", "99", false); !ok || rider != "5" {
		t.Errorf("offered driver: got rider %q ok=%v, want 5 true", rider, ok)
	}

	for _, cmd := range []string{
		contracts.DriverCmdTripAccept, contracts.DriverCmdTripDecline, contracts.DriverCmdArrived,
		contracts.DriverCmdTripStart, contracts.DriverCmdTripEnd, contracts.DriverCmdTripCancel,
	} {
		t.Run(cmd, func(t *testing.T) {
			conn := dialWS(t, mr, "driver")
			send(t, conn, cmd, map[string]any{"trip_id": "trip-1", "rider_id": "5"})
			if got := readType(t, conn); got != contracts.WSEventError {
				t.Fatalf("want error message, got %q", got)
			}
		})
	}
}

func TestDriverTripRider_AssignmentBeatsLaterOffer(t *testing.T) {
	setupWS(t, &fakeTripClient{})
	offer := messaging.TripCreatedEvent{TripID: "trip-1", UserID: "5"}
	notify(t, messaging.TopicDriverTripRequest, "8", offer)
	notify(t, messaging.TopicTripDriverAssigned, "5", map[string]string{"id": "8", "trip_id": "trip-1"})
	notify(t, messaging.TopicDriverTripRequest, "9", offer)

	if rider, ok := driverTripRider(context.Background(), "trip-1", "8", "", false); !ok || rider != "5" {
		t.Errorf("assigned driver locked out: rider %q ok=%v", rider, ok)
	}
	if _, ok := driverTripRider(context.Background(), "trip-1", "9", "", false); ok {
		t.Error("late offer must not override the assignment")
	}
}

func TestWSDriver_LocationOnlyToAssignedRider(t *testing.T) {
	mr := setupWS(t, &fakeTripClient{})
	notify(t, messaging.TopicTripDriverAssigned, "5", map[string]string{"id": "7", "trip_id": "trip-1"})

	sub := gatewayRdb.Subscribe(context.Background(), "ws:rider:5", "ws:rider:99")
	t.Cleanup(func() { _ = sub.Close() })
	for range 2 {
		if _, err := sub.Receive(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	conn := dialWS(t, mr, "driver")

	for _, rider := range []string{"99", "5"} {
		send(t, conn, contracts.DriverCmdLocation, map[string]any{"lat": 51.2, "lng": 6.7, "rider_id": rider})
	}

	select {
	case msg := <-sub.Channel():
		if msg.Channel != "ws:rider:5" {
			t.Errorf("location reached %s, driver is not assigned to that rider", msg.Channel)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("assigned rider got no location")
	}
}

func TestDriverTripRider_RedisDown(t *testing.T) {
	mr := setupWS(t, &fakeTripClient{})
	mr.SetError("down")

	if _, ok := driverTripRider(context.Background(), "trip-1", "8", "5", false); ok {
		t.Error("accept and decline have no later check and must be refused")
	}
	if rider, ok := driverTripRider(context.Background(), "trip-1", "8", "5", true); !ok || rider != "5" {
		t.Errorf("commands checked by trip-service must pass: rider %q ok=%v", rider, ok)
	}
}

func TestRiderCancelTarget(t *testing.T) {
	setupWS(t, &fakeTripClient{})
	ctx := context.Background()
	if driver, ok := riderCancelTarget(ctx, "trip-1", "5", "3"); !ok || driver != "3" {
		t.Errorf("no record: got %q ok=%v, want the client's driver", driver, ok)
	}

	notify(t, messaging.TopicDriverTripRequest, "8", messaging.TripCreatedEvent{TripID: "trip-1", UserID: "5"})
	if driver, ok := riderCancelTarget(ctx, "trip-1", "5", ""); !ok || driver != "8" {
		t.Errorf("open offer: got %q ok=%v, want driver 8", driver, ok)
	}
	if _, ok := riderCancelTarget(ctx, "trip-1", "7", ""); ok {
		t.Error("another rider's trip must be refused")
	}

	notify(t, messaging.TopicTripDriverAssigned, "5", map[string]string{"id": "9", "trip_id": "trip-1"})
	if driver, _ := riderCancelTarget(ctx, "trip-1", "5", "8"); driver != "9" {
		t.Errorf("assigned: got %q, want driver 9", driver)
	}
}

func TestWSDriver_DeclineGivesUpTheOffer(t *testing.T) {
	mr := setupWS(t, &fakeTripClient{})
	kafkaClient = messaging.NewKafka([]string{"127.0.0.1:1"})
	kafkaClient.Close() // a publish fails instead of panicking
	t.Cleanup(func() { kafkaClient = nil })
	notify(t, messaging.TopicDriverTripRequest, "7", messaging.TripCreatedEvent{TripID: "trip-1", UserID: "5"})
	conn := dialWS(t, mr, "driver")

	send(t, conn, contracts.DriverCmdTripDecline, map[string]any{"trip_id": "trip-1"})

	if got := readType(t, conn); got != contracts.WSEventError {
		t.Fatalf("want the publish error, got %q", got)
	}
	if _, ok := driverTripRider(context.Background(), "trip-1", "7", "", false); ok {
		t.Error("a declined offer can still be accepted")
	}
}

func TestWS_OversizedMessageClosesTheSocket(t *testing.T) {
	mr := setupWS(t, &fakeTripClient{})
	conn := dialWS(t, mr, "rider")

	if err := conn.WriteMessage(websocket.TextMessage, make([]byte, wsReadLimit+1)); err != nil {
		t.Fatal(err)
	}

	_ = conn.SetReadDeadline(time.Now().Add(3 * time.Second))
	if _, _, err := conn.ReadMessage(); !websocket.IsCloseError(err, websocket.CloseMessageTooBig) {
		t.Fatalf("want close 1009, got %v", err)
	}
}
