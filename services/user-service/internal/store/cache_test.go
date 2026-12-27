package store_test

import (
	"context"
	"reflect"
	"strings"
	"testing"
	"time"

	"drova/services/user-service/internal/domain"
	"drova/services/user-service/internal/store"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

func TestUserCache_RoundTripKeepsAllFieldsButPassword(t *testing.T) {
	mr := miniredis.RunT(t)
	cache := store.NewUserCache(redis.NewClient(&redis.Options{Addr: mr.Addr()}))
	ctx := context.Background()

	in := &domain.User{
		ID: 7, Email: "a@b.com", Role: domain.RoleDriver, IsActivated: true,
		CreatedAt:   time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC),
		DisplayName: "Ada", AvatarURL: "https://x/a.svg", Phone: "+4912345678", Address: "Hauptstr. 1",
		TotalTrips: 3, AverageRating: 4.5,
	}
	in.Password.SetHash([]byte("hash-marker"))
	// a new domain.User field has to show up in this fixture
	for i, v := 0, reflect.ValueOf(*in); i < v.NumField(); i++ {
		if v.Field(i).IsZero() {
			t.Fatalf("fixture field %s is empty", v.Type().Field(i).Name)
		}
	}

	if err := cache.Set(ctx, in); err != nil {
		t.Fatal(err)
	}
	got, err := cache.Get(ctx, in.ID)
	if err != nil {
		t.Fatal(err)
	}

	want := *in
	want.Password = domain.User{}.Password
	if !reflect.DeepEqual(got, &want) {
		t.Errorf("cache hit differs from stored user\n got: %+v\nwant: %+v", *got, want)
	}

	raw, err := mr.Get("user:7")
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(raw, "hash-marker") || strings.Contains(raw, "aGFzaC1tYXJrZXI") {
		t.Errorf("password hash ended up in redis: %s", raw)
	}
}
