package events

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"slices"

	"drova/services/trip-service/internal/domain"
	"drova/shared/contracts"
	"drova/shared/messaging"
	pbd "drova/shared/proto/driver"

	"go.uber.org/zap"
)

func haversineKm(lat1, lng1, lat2, lng2 float64) float64 {
	const R = 6371.0
	toRad := func(d float64) float64 { return d * math.Pi / 180 }
	dLat := toRad(lat2 - lat1)
	dLng := toRad(lng2 - lng1)
	a := math.Sin(dLat/2)*math.Sin(dLat/2) +
		math.Cos(toRad(lat1))*math.Cos(toRad(lat2))*math.Sin(dLng/2)*math.Sin(dLng/2)
	return 2 * R * math.Asin(math.Sqrt(a))
}

type DriverConsumer struct {
	kafka   *messaging.Kafka
	service domain.TripService
	log     *zap.SugaredLogger
}

func NewDriverConsumer(kafka *messaging.Kafka, service domain.TripService, log *zap.SugaredLogger) *DriverConsumer {
	return &DriverConsumer{kafka: kafka, service: service, log: log}
}

func (c *DriverConsumer) Start(ctx context.Context) {
	c.kafka.ConsumeMessages(ctx, messaging.TopicDriverTripResponse, "trip-service-driver-response", c.handleDriverResponse)
	c.kafka.ConsumeMessages(ctx, messaging.TopicTripCompleted, "trip-service-completed", c.handleTripCompleted)
	c.kafka.ConsumeMessages(ctx, messaging.TopicTripCancelled, "trip-service-cancelled", c.handleTripCancelled)
	c.kafka.ConsumeMessages(ctx, messaging.TopicTripDriverArrived, "trip-service-arrived", c.handleStatusUpdate("driver_arrived"))
	c.kafka.ConsumeMessages(ctx, messaging.TopicTripInProgress, "trip-service-in-progress", c.handleStatusUpdate("in_progress"))
}

func (c *DriverConsumer) handleDriverResponse(ctx context.Context, payload []byte) error {
	var msg messaging.KafkaMessage
	if err := json.Unmarshal(payload, &msg); err != nil {
		return fmt.Errorf("unmarshal kafka message: %w", err)
	}

	var data messaging.DriverTripResponseData
	if err := json.Unmarshal(msg.Data, &data); err != nil {
		return fmt.Errorf("unmarshal response data: %w", err)
	}

	c.log.Infow("driver response", "type", msg.Type, "trip", data.TripID)

	switch msg.Type {
	case contracts.DriverCmdTripAccept:
		return c.handleTripAccepted(ctx, data)
	case contracts.DriverCmdTripDecline:
		return c.handleTripDeclined(ctx, data)
	default:
		c.log.Warnw("unknown driver response type", "type", msg.Type)
	}
	return nil
}

func (c *DriverConsumer) handleTripAccepted(ctx context.Context, data messaging.DriverTripResponseData) error {
	driver := &pbd.Driver{
		Id:             data.Driver.ID,
		Name:           data.Driver.Name,
		ProfilePicture: data.Driver.ProfilePicture,
		CarPlate:       data.Driver.CarPlate,
	}

	trip, err := c.service.GetTripByID(ctx, data.TripID)
	if err != nil {
		return fmt.Errorf("get trip: %w", err)
	}

	if err := c.service.UpdateTrip(ctx, data.TripID, "accepted", driver); err != nil {
		// redelivery after a failed publish: this driver already holds the trip
		trip, getErr := c.service.GetTripByID(ctx, data.TripID)
		held := []string{"accepted", "driver_arrived", "in_progress"}
		if getErr != nil || trip == nil || !slices.Contains(held, trip.Status) || trip.DriverID != driver.Id {
			return fmt.Errorf("update trip: %w", err)
		}
	}

	notifyPayload, err := driverAssigned(trip, data)
	if err != nil {
		return fmt.Errorf("marshal notification: %w", err)
	}

	return c.kafka.PublishMessage(ctx, messaging.TopicTripDriverAssigned, notifyPayload)
}

// driverAssigned addresses the trip's rider; data.RiderID is client input.
func driverAssigned(trip *domain.TripModel, data messaging.DriverTripResponseData) ([]byte, error) {
	driverData, err := json.Marshal(struct {
		messaging.DriverInfo
		TripID string `json:"trip_id"`
	}{DriverInfo: data.Driver, TripID: data.TripID})
	if err != nil {
		return nil, err
	}
	return json.Marshal(messaging.KafkaMessage{
		Type:    contracts.TripEventDriverAssigned,
		OwnerID: trip.UserID,
		Data:    driverData,
	})
}

func (c *DriverConsumer) handleTripDeclined(ctx context.Context, data messaging.DriverTripResponseData) error {
	c.log.Infow("driver declined", "driver", data.Driver.ID, "trip", data.TripID)

	trip, err := c.service.GetTripByID(ctx, data.TripID)
	if err != nil || trip == nil {
		return fmt.Errorf("get trip: %w", err)
	}
	if trip.Status != "searching" {
		c.log.Warnw("decline ignored, trip not searching", "trip", data.TripID, "status", trip.Status)
		return nil
	}

	if trip.Fare == nil || trip.Fare.Route == nil || len(trip.Fare.Route.Routes) == 0 || len(trip.Fare.Route.Routes[0].Geometry.Coordinates) == 0 {
		c.log.Warnw("trip has incomplete route, cannot retry", "trip", data.TripID)
		return nil
	}

	rawCoords := trip.Fare.Route.Routes[0].Geometry.Coordinates
	pickup := messaging.Coordinate{Lat: rawCoords[0][1], Lng: rawCoords[0][0]}
	dest := messaging.Coordinate{Lat: rawCoords[len(rawCoords)-1][1], Lng: rawCoords[len(rawCoords)-1][0]}
	route := make([]messaging.Coordinate, len(rawCoords))
	for i, p := range rawCoords {
		route[i] = messaging.Coordinate{Lat: p[1], Lng: p[0]}
	}

	event := messaging.TripCreatedEvent{
		TripID:           data.TripID,
		UserID:           trip.UserID,
		PackageSlug:      trip.Fare.PackageSlug,
		Pickup:           pickup,
		Destination:      dest,
		Route:            route,
		ExcludeDriverIDs: []string{data.Driver.ID},
	}

	eventData, err := json.Marshal(event)
	if err != nil {
		return fmt.Errorf("marshal retry event: %w", err)
	}
	msg := messaging.KafkaMessage{
		Type:    messaging.TopicDriverNotInterested,
		OwnerID: trip.UserID,
		Data:    eventData,
	}
	payload, err := json.Marshal(msg)
	if err != nil {
		return fmt.Errorf("marshal retry message: %w", err)
	}
	return c.kafka.PublishMessage(ctx, messaging.TopicDriverNotInterested, payload)
}

// tripSteps is the order a trip runs through once a driver holds it.
var tripSteps = []string{"accepted", "driver_arrived", "in_progress", "completed", "paid"}

func (c *DriverConsumer) handleTripCompleted(ctx context.Context, payload []byte) error {
	var msg messaging.KafkaMessage
	if err := json.Unmarshal(payload, &msg); err != nil {
		return fmt.Errorf("unmarshal: %w", err)
	}
	var data messaging.TripStatusEvent
	if err := json.Unmarshal(msg.Data, &data); err != nil {
		return fmt.Errorf("unmarshal status event: %w", err)
	}

	trip, err := c.assignedTrip(ctx, data.TripID, data.DriverID)
	if err != nil || trip == nil {
		return err
	}
	at := slices.Index(tripSteps, trip.Status)
	if at < 0 || trip.Status == "paid" {
		c.log.Warnw("trip end ignored", "trip", data.TripID, "status", trip.Status)
		return nil
	}
	// arrived and start are sent once and can get lost; the driver's trip end implies them
	for _, next := range tripSteps[at+1 : slices.Index(tripSteps, "completed")+1] {
		if err := c.service.UpdateTrip(ctx, data.TripID, next, nil); err != nil {
			return fmt.Errorf("complete trip: %w", err)
		}
	}
	if trip.Fare == nil {
		c.log.Warnw("trip has no fare, skipping payment", "trip", data.TripID)
		return nil
	}

	paymentData := messaging.PaymentTripData{
		TripID:   data.TripID,
		UserID:   trip.UserID,
		DriverID: data.DriverID,
		Amount:   billedAmount(trip.Fare, data.ActualLat, data.ActualLng),
		Currency: "eur",
	}
	paymentBytes, err := json.Marshal(paymentData)
	if err != nil {
		return fmt.Errorf("marshal payment data: %w", err)
	}
	paymentMsg := messaging.KafkaMessage{
		Type:    messaging.TopicPaymentCreateSession,
		OwnerID: trip.UserID,
		Data:    paymentBytes,
	}
	paymentPayload, err := json.Marshal(paymentMsg)
	if err != nil {
		return fmt.Errorf("marshal payment message: %w", err)
	}
	if err := c.kafka.PublishMessage(ctx, messaging.TopicPaymentCreateSession, paymentPayload); err != nil {
		return fmt.Errorf("publish payment create_session: %w", err)
	}
	c.log.Infow("payment session requested", "trip", data.TripID, "amount", paymentData.Amount)
	return nil
}

// billedAmount lowers the price when the trip ended well before the destination.
func billedAmount(fare *domain.RideFareModel, endLat, endLng float64) int64 {
	full := int64(fare.TotalPriceInCents)
	if endLat == 0 || endLng == 0 || fare.Route == nil || len(fare.Route.Routes) == 0 {
		return full
	}
	coords := fare.Route.Routes[0].Geometry.Coordinates
	if len(coords) == 0 {
		return full
	}
	from, to := coords[0], coords[len(coords)-1]
	planned := haversineKm(from[1], from[0], to[1], to[0]) // both as the crow flies
	driven := haversineKm(from[1], from[0], endLat, endLng)
	if planned == 0 || driven >= planned*0.95 {
		return full
	}
	return int64(float64(full) * max(driven/planned, 0.1))
}

func (c *DriverConsumer) handleTripCancelled(ctx context.Context, payload []byte) error {
	var msg messaging.KafkaMessage
	if err := json.Unmarshal(payload, &msg); err != nil {
		c.log.Warnw("handleTripCancelled: unmarshal envelope", "err", err)
		return nil
	}
	var data messaging.TripCancelledEvent
	if err := json.Unmarshal(msg.Data, &data); err != nil {
		c.log.Warnw("handleTripCancelled: unmarshal data", "err", err)
		return nil
	}
	// only the sender's own ID comes from the JWT, the other one is client input
	actorID := data.RiderID
	if msg.Type == contracts.TripEventCancelledByDriver {
		actorID = data.DriverID
	}
	return c.service.CancelTrip(ctx, data.TripID, actorID)
}

func (c *DriverConsumer) handleStatusUpdate(status string) func(context.Context, []byte) error {
	return func(ctx context.Context, payload []byte) error {
		var msg messaging.KafkaMessage
		if err := json.Unmarshal(payload, &msg); err != nil {
			c.log.Warnw("handleStatusUpdate: unmarshal envelope", "status", status, "err", err)
			return nil
		}
		var data messaging.TripStatusEvent
		if err := json.Unmarshal(msg.Data, &data); err != nil {
			c.log.Warnw("handleStatusUpdate: unmarshal data", "status", status, "err", err)
			return nil
		}
		trip, err := c.assignedTrip(ctx, data.TripID, data.DriverID)
		if err != nil || trip == nil {
			return err
		}
		if slices.Index(tripSteps, trip.Status) >= slices.Index(tripSteps, status) { // redelivery or late
			return nil
		}
		return c.service.UpdateTrip(ctx, data.TripID, status, nil)
	}
}

// assignedTrip returns nil without error if driverID is not the trip's driver.
func (c *DriverConsumer) assignedTrip(ctx context.Context, tripID, driverID string) (*domain.TripModel, error) {
	trip, err := c.service.GetTripByID(ctx, tripID)
	if err != nil {
		return nil, fmt.Errorf("get trip: %w", err)
	}
	if trip.DriverID == "" {
		return nil, fmt.Errorf("trip %s has no driver yet", tripID) // accept may still be in flight
	}
	if trip.DriverID != driverID {
		c.log.Warnw("status from unassigned driver", "trip", tripID, "driver", driverID)
		return nil, nil
	}
	return trip, nil
}
