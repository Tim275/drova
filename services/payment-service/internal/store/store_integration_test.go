//go:build integration

package store

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"drova/services/payment-service/internal/domain"
	"drova/services/payment-service/pkg/types"

	"github.com/jackc/pgx/v5/pgxpool"
)

// newTestStore applies the real migrations to temp tables, which live on one connection.
func newTestStore(t *testing.T) domain.PaymentStore {
	t.Helper()
	dsn := os.Getenv("TEST_DB_URL")
	if dsn == "" {
		t.Skip("TEST_DB_URL not set")
	}
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		t.Fatal(err)
	}
	cfg.MaxConns = 1
	ctx := context.Background()
	db, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(db.Close)

	files, err := filepath.Glob("../../migrations/*.up.sql")
	if err != nil || len(files) == 0 {
		t.Fatalf("no migrations found: %v", err)
	}
	for _, f := range files {
		sql, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		temp := strings.Replace(string(sql), "CREATE TABLE", "CREATE TEMP TABLE", 1)
		if _, err := db.Exec(ctx, temp); err != nil {
			t.Fatalf("%s: %v", f, err)
		}
	}
	return NewPaymentStore(db)
}

func TestGetByTripID(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	// the consumer reads "nil, nil" as "create the first session"
	if p, err := s.GetByTripID(ctx, "unknown"); p != nil || err != nil {
		t.Fatalf("no payment yet: want nil, nil, got %v, %v", p, err)
	}

	saved := &domain.Payment{
		TripID: "trip-1", UserID: 7, DriverID: "8", AmountCents: 1250, Currency: "eur",
		Status: types.PaymentStatusPending, StripeSessionID: "cs_test_1", CreatedAt: time.Now(),
	}
	if err := s.Save(ctx, saved); err != nil {
		t.Fatal(err)
	}
	got, err := s.GetByTripID(ctx, "trip-1")
	if err != nil {
		t.Fatal(err)
	}
	if got == nil || got.StripeSessionID != "cs_test_1" || got.Status != types.PaymentStatusPending || got.AmountCents != 1250 {
		t.Fatalf("saved payment not returned: %+v", got)
	}
}

func TestMarkSuccess(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	// a paid session without a row must not be logged as marked
	if err := s.MarkSuccess(ctx, "cs_test_unknown", time.Now()); err == nil {
		t.Fatal("unknown session: want an error, got nil")
	}

	pending := &domain.Payment{
		TripID: "trip-2", UserID: 7, DriverID: "8", AmountCents: 1250, Currency: "eur",
		Status: types.PaymentStatusPending, StripeSessionID: "cs_test_2", CreatedAt: time.Now(),
	}
	if err := s.Save(ctx, pending); err != nil {
		t.Fatal(err)
	}
	for range 2 { // the event may come twice
		if err := s.MarkSuccess(ctx, "cs_test_2", time.Now()); err != nil {
			t.Fatal(err)
		}
	}
	got, err := s.GetByTripID(ctx, "trip-2")
	if err != nil {
		t.Fatal(err)
	}
	if got.Status != types.PaymentStatusSuccess || got.PlatformFeeCents != 250 || got.DriverPayoutCents != 1000 {
		t.Fatalf("payment not marked: %+v", got)
	}
}
