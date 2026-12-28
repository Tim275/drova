package main

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"drova/services/api-gateway/grpc_clients"
	pbt "drova/shared/proto/trip"

	"github.com/sony/gobreaker"
	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// ── handleHealth ──────────────────────────────────────────────────────────────

func TestHandleHealth_Returns200(t *testing.T) {
	r := httptest.NewRequest(http.MethodGet, "/health", nil)
	w := httptest.NewRecorder()
	handleHealth(w, r)

	if w.Code != http.StatusOK {
		t.Errorf("want 200, got %d", w.Code)
	}
	if ct := w.Header().Get("Content-Type"); ct != "application/json" {
		t.Errorf("want application/json, got %q", ct)
	}
}

func TestHandleHealth_BodyContainsAlive(t *testing.T) {
	r := httptest.NewRequest(http.MethodGet, "/health", nil)
	w := httptest.NewRecorder()
	handleHealth(w, r)

	var resp map[string]any
	if err := json.NewDecoder(w.Body).Decode(&resp); err != nil {
		t.Fatalf("invalid JSON: %v", err)
	}
	if resp["data"] != "i am alive" {
		t.Errorf("want data='i am alive', got %v", resp["data"])
	}
}

// ── handleConfig ──────────────────────────────────────────────────────────────

func TestHandleConfig_Returns200WithKeys(t *testing.T) {
	r := httptest.NewRequest(http.MethodGet, "/config", nil)
	w := httptest.NewRecorder()
	handleConfig(w, r)

	if w.Code != http.StatusOK {
		t.Errorf("want 200, got %d", w.Code)
	}
	var resp map[string]string
	if err := json.NewDecoder(w.Body).Decode(&resp); err != nil {
		t.Fatalf("invalid JSON: %v", err)
	}
	if _, ok := resp["mapboxToken"]; !ok {
		t.Error("expected 'mapboxToken' key in response")
	}
	if _, ok := resp["stripePublishableKey"]; !ok {
		t.Error("expected 'stripePublishableKey' key in response")
	}
}

// ── handleReadyz ──────────────────────────────────────────────────────────────

type okKafka struct{}

func (okKafka) Ping(_ context.Context) error { return nil }

type failKafka struct{}

func (failKafka) Ping(_ context.Context) error { return errors.New("kafka down") }

func TestHandleReadyz_KafkaOK(t *testing.T) {
	handler := handleReadyz(okKafka{})
	r := httptest.NewRequest(http.MethodGet, "/readyz", nil)
	w := httptest.NewRecorder()
	handler(w, r)

	if w.Code != http.StatusOK {
		t.Errorf("want 200, got %d", w.Code)
	}
}

func TestHandleReadyz_KafkaDown_Returns503(t *testing.T) {
	handler := handleReadyz(failKafka{})
	r := httptest.NewRequest(http.MethodGet, "/readyz", nil)
	w := httptest.NewRecorder()
	handler(w, r)

	if w.Code != http.StatusServiceUnavailable {
		t.Errorf("want 503, got %d", w.Code)
	}
}

// ── handleTripHistory ─────────────────────────────────────────────────────────

func TestHandleTripHistory_NoToken_Returns401(t *testing.T) {
	r := httptest.NewRequest(http.MethodGet, "/trips/history", nil)
	w := httptest.NewRecorder()
	handleTripHistory(w, r)

	if w.Code != http.StatusUnauthorized {
		t.Errorf("want 401, got %d", w.Code)
	}
}

func TestHandleTripHistory_InvalidToken_Returns401(t *testing.T) {
	r := httptest.NewRequest(http.MethodGet, "/trips/history", nil)
	r.Header.Set("Authorization", "Bearer not.a.real.token")
	w := httptest.NewRecorder()
	handleTripHistory(w, r)

	if w.Code != http.StatusUnauthorized {
		t.Errorf("want 401, got %d", w.Code)
	}
}

// ── handleDriverHistory ───────────────────────────────────────────────────────

func TestHandleDriverHistory_NoAuth_Returns401(t *testing.T) {
	r := httptest.NewRequest(http.MethodGet, "/trips/driver-history", nil)
	w := httptest.NewRecorder()
	handleDriverHistory(w, r)

	if w.Code != http.StatusUnauthorized {
		t.Errorf("want 401, got %d", w.Code)
	}
}

// ── handleTripStart ───────────────────────────────────────────────────────────

func TestHandleTripStart_BadJSON_Returns400(t *testing.T) {
	r := httptest.NewRequest(http.MethodPost, "/trip/start", strings.NewReader("not-json"))
	w := httptest.NewRecorder()
	handleTripStart(w, r)

	if w.Code != http.StatusBadRequest {
		t.Errorf("want 400, got %d", w.Code)
	}
}

func TestHandleTripStart_EmptyBody_Returns400(t *testing.T) {
	r := httptest.NewRequest(http.MethodPost, "/trip/start", strings.NewReader(""))
	w := httptest.NewRecorder()
	handleTripStart(w, r)

	if w.Code != http.StatusBadRequest {
		t.Errorf("want 400, got %d", w.Code)
	}
}

// ── handleTripPreview ─────────────────────────────────────────────────────────

func TestHandleTripPreview_BadJSON_Returns400(t *testing.T) {
	r := httptest.NewRequest(http.MethodPost, "/trip/preview", strings.NewReader("{invalid"))
	w := httptest.NewRecorder()
	handleTripPreview(w, r)

	if w.Code != http.StatusBadRequest {
		t.Errorf("want 400, got %d", w.Code)
	}
}

func TestHandleTripPreview_EmptyBody_Returns400(t *testing.T) {
	r := httptest.NewRequest(http.MethodPost, "/trip/preview", strings.NewReader(""))
	w := httptest.NewRecorder()
	handleTripPreview(w, r)

	if w.Code != http.StatusBadRequest {
		t.Errorf("want 400, got %d", w.Code)
	}
}

type identityTripClient struct {
	pbt.TripServiceClient
	userID string
}

func (f *identityTripClient) PreviewTrip(_ context.Context, in *pbt.PreviewTripRequest, _ ...grpc.CallOption) (*pbt.PreviewTripResponse, error) {
	f.userID = in.GetUserID()
	return &pbt.PreviewTripResponse{}, nil
}

func (f *identityTripClient) CreateTrip(_ context.Context, in *pbt.CreateTripRequest, _ ...grpc.CallOption) (*pbt.CreateTripResponse, error) {
	f.userID = in.GetUserID()
	return &pbt.CreateTripResponse{}, nil
}

func TestTripRoutes_UserIDComesFromToken(t *testing.T) {
	jwtSecret = testSecret
	grpc_clients.InitBreakers(zap.NewNop().Sugar())
	fake := &identityTripClient{}
	prev := grpc_clients.TripClient
	grpc_clients.TripClient = fake
	t.Cleanup(func() { grpc_clients.TripClient = prev })

	tests := []struct {
		path    string
		handler http.HandlerFunc
		body    string
	}{
		{"/trip/preview", handleTripPreview, `{"userID":"999"}`},
		{"/trip/start", handleTripStart, `{"rideFareID":"f1","userID":"999"}`},
	}
	for _, tt := range tests {
		t.Run(tt.path, func(t *testing.T) {
			fake.userID = ""
			r := httptest.NewRequest(http.MethodPost, tt.path, strings.NewReader(tt.body))
			r.Header.Set("Authorization", "Bearer "+makeTestToken(t, testSecret, 42, time.Hour))
			w := httptest.NewRecorder()
			requireAuth(tt.handler)(w, r)

			if w.Code != http.StatusCreated {
				t.Fatalf("want 201, got %d", w.Code)
			}
			if fake.userID != "42" {
				t.Errorf("want userID 42 from token, got %q", fake.userID)
			}
		})
	}
}

// ── handleTripRate ────────────────────────────────────────────────────────────

func TestHandleTripRate_BadJSON_Returns400(t *testing.T) {
	r := httptest.NewRequest(http.MethodPost, "/trip/rate", strings.NewReader("bad"))
	w := httptest.NewRecorder()
	handleTripRate(w, r)

	if w.Code != http.StatusBadRequest {
		t.Errorf("want 400, got %d", w.Code)
	}
}

type failingTripClient struct {
	pbt.TripServiceClient
	err error
}

func (f failingTripClient) CreateTrip(context.Context, *pbt.CreateTripRequest, ...grpc.CallOption) (*pbt.CreateTripResponse, error) {
	return nil, f.err
}

func (f failingTripClient) RateTrip(context.Context, *pbt.RateTripRequest, ...grpc.CallOption) (*pbt.RateTripResponse, error) {
	return nil, f.err
}

func (f failingTripClient) PreviewTrip(context.Context, *pbt.PreviewTripRequest, ...grpc.CallOption) (*pbt.PreviewTripResponse, error) {
	return nil, f.err
}

func (f failingTripClient) GetTripsByUser(context.Context, *pbt.GetTripsRequest, ...grpc.CallOption) (*pbt.TripsResponse, error) {
	return nil, f.err
}

func (f failingTripClient) GetTripsByDriver(context.Context, *pbt.GetTripsRequest, ...grpc.CallOption) (*pbt.DriverTripsResponse, error) {
	return nil, f.err
}

func TestTripRoutes_ErrorStatus(t *testing.T) {
	jwtSecret = testSecret
	prev := grpc_clients.TripClient
	t.Cleanup(func() { grpc_clients.TripClient = prev })

	for path, handler := range map[string]http.HandlerFunc{
		"/trip/start":           handleTripStart,
		"/trip/rate":            handleTripRate,
		"/trip/preview":         handleTripPreview,
		"/trips/history":        handleTripHistory,
		"/trips/driver-history": handleDriverHistory,
	} {
		grpc_clients.InitBreakers(zap.NewNop().Sugar())
		for code, want := range map[codes.Code]int{
			codes.NotFound:         http.StatusNotFound,
			codes.InvalidArgument:  http.StatusBadRequest,
			codes.Internal:         http.StatusInternalServerError,
			codes.Unavailable:      http.StatusServiceUnavailable,
			codes.DeadlineExceeded: http.StatusServiceUnavailable,
			codes.Canceled:         499,
		} {
			grpc_clients.TripClient = failingTripClient{err: status.Error(code, "x")}
			r := httptest.NewRequest(http.MethodPost, path, strings.NewReader(`{}`))
			r.Header.Set("Authorization", "Bearer "+makeTestToken(t, testSecret, 42, time.Hour))
			w := httptest.NewRecorder()
			requireAuth(handler)(w, r)
			if w.Code != want {
				t.Errorf("%s %v: want %d, got %d", path, code, want, w.Code)
			}
		}
	}
}

func TestGrpcErrToHTTP_BreakerRejects(t *testing.T) {
	for _, err := range []error{gobreaker.ErrOpenState, gobreaker.ErrTooManyRequests} {
		w := httptest.NewRecorder()
		grpcErrToHTTP(w, err)
		if w.Code != http.StatusServiceUnavailable {
			t.Errorf("%v: want 503, got %d", err, w.Code)
		}
	}
}

// ── handleRegister ────────────────────────────────────────────────────────────

func TestHandleRegister_BadJSON_Returns400(t *testing.T) {
	r := httptest.NewRequest(http.MethodPost, "/v1/users/register", strings.NewReader("{bad json"))
	w := httptest.NewRecorder()
	handleRegister(w, r)

	if w.Code != http.StatusBadRequest {
		t.Errorf("want 400, got %d", w.Code)
	}
}

func TestHandleRegister_EmptyBody_Returns400(t *testing.T) {
	r := httptest.NewRequest(http.MethodPost, "/v1/users/register", strings.NewReader(""))
	w := httptest.NewRecorder()
	handleRegister(w, r)

	if w.Code != http.StatusBadRequest {
		t.Errorf("want 400, got %d", w.Code)
	}
}

// ── handleGetMe ───────────────────────────────────────────────────────────────

func TestHandleGetMe_NoToken_Returns401(t *testing.T) {
	r := httptest.NewRequest(http.MethodGet, "/v1/users/me", nil)
	w := httptest.NewRecorder()
	handleGetMe(w, r)

	if w.Code != http.StatusUnauthorized {
		t.Errorf("want 401, got %d", w.Code)
	}
}

func TestHandleGetMe_InvalidToken_Returns401(t *testing.T) {
	r := httptest.NewRequest(http.MethodGet, "/v1/users/me", nil)
	r.Header.Set("Authorization", "Bearer garbage.token.here")
	w := httptest.NewRecorder()
	handleGetMe(w, r)

	if w.Code != http.StatusUnauthorized {
		t.Errorf("want 401, got %d", w.Code)
	}
}

// ── handleUpdateProfile ───────────────────────────────────────────────────────

func TestHandleUpdateProfile_NoToken_Returns401(t *testing.T) {
	r := httptest.NewRequest(http.MethodPut, "/v1/users/profile", strings.NewReader(`{}`))
	w := httptest.NewRecorder()
	handleUpdateProfile(w, r)

	if w.Code != http.StatusUnauthorized {
		t.Errorf("want 401, got %d", w.Code)
	}
}

func TestHandleUpdateProfile_InvalidToken_Returns401(t *testing.T) {
	r := httptest.NewRequest(http.MethodPut, "/v1/users/profile", strings.NewReader(`{}`))
	r.Header.Set("Authorization", "Bearer not.valid.token")
	w := httptest.NewRecorder()
	handleUpdateProfile(w, r)

	if w.Code != http.StatusUnauthorized {
		t.Errorf("want 401, got %d", w.Code)
	}
}

func TestHandleUpdateProfile_ValidToken_BadJSON_Returns400(t *testing.T) {
	jwtSecret = testSecret
	claims := &gatewayClaims{}
	claims.UserID = 42
	ctx := context.WithValue(context.Background(), claimsKey, claims)

	r := httptest.NewRequest(http.MethodPut, "/v1/users/profile", strings.NewReader("{bad"))
	r = r.WithContext(ctx)
	w := httptest.NewRecorder()
	handleUpdateProfile(w, r)

	if w.Code != http.StatusBadRequest {
		t.Errorf("want 400, got %d", w.Code)
	}
}
