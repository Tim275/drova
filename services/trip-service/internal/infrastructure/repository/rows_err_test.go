package repository

import (
	"context"
	"testing"

	"drova/services/trip-service/internal/infrastructure/pgtest"
)

func TestTripHistory_BrokenReadIsAnError(t *testing.T) {
	user := []string{"t1", "u1", "completed", "", "", "", "", "0", "0", "", "", "0", "0", "", "0", "", "0"}
	if trips, err := NewPostgresRepository(pgtest.BrokenRead(t, user...)).GetTripsByUser(context.Background(), "u1"); err == nil {
		t.Errorf("rider: got %d trips and no error, the list is cut off", len(trips))
	}

	driver := []string{"t1", "u1", "completed", "", "", "0", "", "", "0", "0", "", "0"}
	if trips, err := NewPostgresRepository(pgtest.BrokenRead(t, driver...)).GetTripsByDriver(context.Background(), "d1"); err == nil {
		t.Errorf("driver: got %d trips and no error, the list is cut off", len(trips))
	}
}
