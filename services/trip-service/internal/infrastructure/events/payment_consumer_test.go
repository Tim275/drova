package events

import (
	"context"
	"encoding/json"
	"testing"

	"drova/services/trip-service/internal/domain"
	"drova/shared/messaging"

	"go.uber.org/zap"
)

func TestHandlePaymentSuccess_Redelivery(t *testing.T) {
	data, err := json.Marshal(messaging.PaymentStatusUpdate{TripID: "t1"})
	if err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(messaging.KafkaMessage{Data: data})
	if err != nil {
		t.Fatal(err)
	}
	for status, wantErr := range map[string]bool{"paid": false, "in_progress": true} {
		svc := takenTripService{trip: &domain.TripModel{Status: status}}
		c := NewPaymentConsumer(nil, svc, zap.NewNop().Sugar())
		if err := c.handlePaymentSuccess(context.Background(), raw); (err != nil) != wantErr {
			t.Errorf("trip %s: err = %v, want error %v", status, err, wantErr)
		}
	}
}
