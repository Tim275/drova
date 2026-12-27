package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"strconv"
	"time"

	"drova/services/api-gateway/grpc_clients"
	"drova/shared/contracts"
	"drova/shared/env"
	"drova/shared/messaging"
	pbd "drova/shared/proto/driver"
	pbt "drova/shared/proto/trip"
	pbu "drova/shared/proto/user"

	"github.com/sony/gobreaker"
	"github.com/stripe/stripe-go/v81"
	"github.com/stripe/stripe-go/v81/webhook"
	"go.uber.org/zap"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

const webhookDedupTTL = 24 * time.Hour

// overridable in tests
var publishPaymentSuccess = func(ctx context.Context, msg []byte) error {
	return kafkaClient.PublishMessage(ctx, messaging.TopicPaymentSuccess, msg)
}

var userServiceProxy = func() *httputil.ReverseProxy {
	rawURL := env.GetString("USER_SERVICE_HTTP_URL", "http://user-service:8082")
	target, err := url.Parse(rawURL)
	if err != nil {
		panic("invalid USER_SERVICE_HTTP_URL: " + err.Error())
	}
	p := httputil.NewSingleHostReverseProxy(target)
	p.Transport = &http.Transport{
		DialContext: (&net.Dialer{
			Timeout: 3 * time.Second,
		}).DialContext,
		ResponseHeaderTimeout: 15 * time.Second,
	}
	p.ErrorHandler = func(w http.ResponseWriter, r *http.Request, err error) {
		appLog.Warnw("user-service proxy error", "err", err)
		http.Error(w, "user service unavailable", http.StatusBadGateway)
	}
	p.ModifyResponse = func(res *http.Response) error {
		if res.StatusCode >= 500 {
			appLog.Warnw("user-service proxy upstream error", "status", res.StatusCode)
		}
		return nil
	}
	return p
}()

// handleRefresh proxies POST /v1/auth/refresh to user-service so that
// httpOnly cookies are preserved end-to-end without re-implementing token logic here.
func handleRefresh(w http.ResponseWriter, r *http.Request) {
	userServiceProxy.ServeHTTP(w, r)
}

var (
	mapboxPublicToken    = env.GetString("MAPBOX_PUBLIC_TOKEN", "")
	stripePublishableKey = env.GetString("STRIPE_PUBLIC_KEY", "")
)

func handleHealth(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, contracts.APIResponse{Data: "i am alive"})
}

func handleReadyz(kafka interface {
	Ping(ctx context.Context) error
}) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if err := kafka.Ping(r.Context()); err != nil {
			appLog.Warnw("readyz: kafka unreachable", "err", err)
			http.Error(w, "kafka unavailable", http.StatusServiceUnavailable)
			return
		}
		writeJSON(w, http.StatusOK, contracts.APIResponse{Data: "ready"})
	}
}

func handleConfig(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{
		"mapboxToken":          mapboxPublicToken,
		"stripePublishableKey": stripePublishableKey,
	})
}

func handleTripStart(w http.ResponseWriter, r *http.Request) {
	r.Body = http.MaxBytesReader(w, r.Body, 64<<10)
	defer r.Body.Close()
	var reqBody startTripRequest
	if err := json.NewDecoder(r.Body).Decode(&reqBody); err != nil {
		http.Error(w, "failed to parse JSON data", http.StatusBadRequest)
		return
	}
	claims := claimsFromContext(r.Context())
	if claims == nil {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}
	userID := fmt.Sprintf("%d", claims.UserID)

	var tripID string
	_, err := grpc_clients.TripBreaker.Execute(func() (interface{}, error) {
		trip, err := grpc_clients.TripClient.CreateTrip(r.Context(), reqBody.toProto(userID))
		if err != nil {
			return nil, err
		}
		tripID = trip.GetTripID()
		return nil, nil
	})
	if err != nil {
		if err == gobreaker.ErrOpenState {
			appLog.Warnw("trip service circuit open")
			http.Error(w, "trip service temporarily unavailable", http.StatusServiceUnavailable)
			return
		}
		appLog.Errorw("create trip", zap.Error(err))
		http.Error(w, "failed to start trip", http.StatusInternalServerError)
		return
	}

	writeJSON(w, http.StatusCreated, contracts.APIResponse{Data: map[string]string{"tripID": tripID}})
}

func handleTripPreview(w http.ResponseWriter, r *http.Request) {
	r.Body = http.MaxBytesReader(w, r.Body, 64<<10)
	defer r.Body.Close()
	var reqBody previewTripRequest
	if err := json.NewDecoder(r.Body).Decode(&reqBody); err != nil {
		http.Error(w, "failed to parse JSON data", http.StatusBadRequest)
		return
	}
	claims := claimsFromContext(r.Context())
	if claims == nil {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}
	userID := fmt.Sprintf("%d", claims.UserID)

	var result interface{}
	var businessErr error
	_, err := grpc_clients.TripBreaker.Execute(func() (interface{}, error) {
		preview, err := grpc_clients.TripClient.PreviewTrip(r.Context(), reqBody.toProto(userID))
		if err != nil {
			if !grpc_clients.IsBreakerError(err) {
				businessErr = err
				return nil, nil
			}
			return nil, err
		}
		result = preview
		return nil, nil
	})
	if businessErr != nil {
		appLog.Warnw("preview trip: no route", zap.Error(businessErr))
		http.Error(w, "no route found for the given locations", http.StatusBadRequest)
		return
	}
	if err != nil {
		if err == gobreaker.ErrOpenState {
			appLog.Warnw("trip service circuit open")
			http.Error(w, "trip service temporarily unavailable", http.StatusServiceUnavailable)
			return
		}
		appLog.Errorw("preview trip", zap.Error(err))
		http.Error(w, "failed to preview trip", http.StatusInternalServerError)
		return
	}

	writeJSON(w, http.StatusCreated, contracts.APIResponse{Data: result})
}

func handleNearbyDrivers(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	lat, err := strconv.ParseFloat(q.Get("lat"), 64)
	if err != nil {
		http.Error(w, "invalid lat", http.StatusBadRequest)
		return
	}
	lng, err := strconv.ParseFloat(q.Get("lng"), 64)
	if err != nil {
		http.Error(w, "invalid lng", http.StatusBadRequest)
		return
	}
	radius, _ := strconv.ParseFloat(q.Get("radius_km"), 64)

	ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
	defer cancel()
	resp, err := grpc_clients.DriverClient.GetNearbyDrivers(ctx, &pbd.NearbyDriversRequest{
		Lat: lat, Lng: lng, RadiusKm: radius, PackageSlug: q.Get("package"),
	})
	if err != nil {
		appLog.Warnw("nearby drivers", zap.Error(err))
		writeJSON(w, http.StatusOK, map[string]any{"drivers": []any{}})
		return
	}

	type nearbyDriver struct {
		ID          string  `json:"id"`
		Lat         float64 `json:"lat"`
		Lng         float64 `json:"lng"`
		PackageSlug string  `json:"packageSlug"`
	}
	out := make([]nearbyDriver, 0, len(resp.GetDrivers()))
	for _, d := range resp.GetDrivers() {
		loc := d.GetLocation()
		out = append(out, nearbyDriver{ID: d.GetId(), Lat: loc.GetLatitude(), Lng: loc.GetLongitude(), PackageSlug: d.GetPackageSlug()})
	}
	writeJSON(w, http.StatusOK, map[string]any{"drivers": out})
}

var esHTTP = &http.Client{Timeout: 5 * time.Second}

func handleTripSearch(w http.ResponseWriter, r *http.Request) {
	claims := claimsFromContext(r.Context())
	if claims == nil {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}
	q := r.URL.Query()

	must := []any{
		map[string]any{"term": map[string]any{"user_id": fmt.Sprintf("%d", claims.UserID)}},
	}
	if s := q.Get("status"); s != "" {
		must = append(must, map[string]any{"term": map[string]any{"status": s}})
	}
	created := map[string]any{}
	if f := q.Get("from"); f != "" {
		created["gte"] = f
	}
	if t := q.Get("to"); t != "" {
		created["lte"] = t
	}
	if len(created) > 0 {
		must = append(must, map[string]any{"range": map[string]any{"created_at": created}})
	}
	if mp := q.Get("min_price"); mp != "" {
		if v, err := strconv.ParseInt(mp, 10, 64); err == nil {
			must = append(must, map[string]any{"range": map[string]any{"price_cents": map[string]any{"gte": v}}})
		}
	}

	query, err := json.Marshal(map[string]any{
		"size":  50,
		"sort":  []any{map[string]any{"created_at": map[string]any{"order": "desc"}}},
		"query": map[string]any{"bool": map[string]any{"must": must}},
	})
	if err != nil {
		http.Error(w, "bad query", http.StatusInternalServerError)
		return
	}

	esURL := env.GetString("ELASTICSEARCH_URL", "http://elasticsearch:9200")
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, esURL+"/trips/_search", bytes.NewReader(query))
	if err != nil {
		http.Error(w, "search unavailable", http.StatusServiceUnavailable)
		return
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := esHTTP.Do(req)
	if err != nil {
		appLog.Warnw("trip search", zap.Error(err))
		writeJSON(w, http.StatusOK, map[string]any{"trips": []any{}})
		return
	}
	defer resp.Body.Close()

	var esResp struct {
		Hits struct {
			Hits []struct {
				Source json.RawMessage `json:"_source"`
			} `json:"hits"`
		} `json:"hits"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&esResp); err != nil {
		writeJSON(w, http.StatusOK, map[string]any{"trips": []any{}})
		return
	}
	trips := make([]json.RawMessage, 0, len(esResp.Hits.Hits))
	for _, h := range esResp.Hits.Hits {
		trips = append(trips, h.Source)
	}
	writeJSON(w, http.StatusOK, map[string]any{"trips": trips})
}

func handleWsTicket(w http.ResponseWriter, r *http.Request) {
	claims := claimsFromContext(r.Context())
	if claims == nil {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}
	if gatewayRdb == nil {
		http.Error(w, "tickets unavailable", http.StatusServiceUnavailable)
		return
	}
	b := make([]byte, 32)
	if _, err := rand.Read(b); err != nil {
		appLog.Errorw("ticket rand", zap.Error(err))
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	}
	ticket := hex.EncodeToString(b)
	value := fmt.Sprintf("%d|%s|%s", claims.UserID, claims.Role, claims.ID)
	if err := gatewayRdb.Set(r.Context(), "wstkt:"+ticket, value, 30*time.Second).Err(); err != nil {
		appLog.Errorw("ticket store", zap.Error(err))
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"ticket": ticket})
}

func handleTripHistory(w http.ResponseWriter, r *http.Request) {
	claims := claimsFromContext(r.Context())
	if claims == nil {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}
	userID := fmt.Sprintf("%d", claims.UserID)

	trips := []*pbt.TripHistoryItem{} // an empty history is [], not null
	_, histErr := grpc_clients.TripBreaker.Execute(func() (interface{}, error) {
		ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
		defer cancel()
		res, err := grpc_clients.TripClient.GetTripsByUser(ctx, &pbt.GetTripsRequest{Id: userID})
		if err != nil {
			return nil, err
		}
		trips = append(trips, res.GetTrips()...)
		return nil, nil
	})
	if histErr != nil {
		if histErr == gobreaker.ErrOpenState {
			http.Error(w, "trip service temporarily unavailable", http.StatusServiceUnavailable)
			return
		}
		appLog.Errorw("trip history", zap.Error(histErr))
		http.Error(w, "trip service unavailable", http.StatusServiceUnavailable)
		return
	}
	writeJSON(w, http.StatusOK, trips)
}

func handleDriverHistory(w http.ResponseWriter, r *http.Request) {
	claims := claimsFromContext(r.Context())
	if claims == nil {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}
	driverID := fmt.Sprintf("%d", claims.UserID)

	trips := []*pbt.DriverTripHistoryItem{} // an empty history is [], not null
	_, err := grpc_clients.TripBreaker.Execute(func() (interface{}, error) {
		ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
		defer cancel()
		res, err := grpc_clients.TripClient.GetTripsByDriver(ctx, &pbt.GetTripsRequest{Id: driverID})
		if err != nil {
			return nil, err
		}
		trips = append(trips, res.GetTrips()...)
		return nil, nil
	})
	if err != nil {
		if err == gobreaker.ErrOpenState {
			http.Error(w, "trip service temporarily unavailable", http.StatusServiceUnavailable)
			return
		}
		appLog.Errorw("driver history", zap.Error(err))
		http.Error(w, "trip service unavailable", http.StatusServiceUnavailable)
		return
	}
	writeJSON(w, http.StatusOK, trips)
}

func handleTripRate(w http.ResponseWriter, r *http.Request) {
	r.Body = http.MaxBytesReader(w, r.Body, 64<<10)
	defer r.Body.Close()
	var req struct {
		TripID string `json:"trip_id"`
		Rating int32  `json:"rating"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "invalid json", http.StatusBadRequest)
		return
	}
	claims := claimsFromContext(r.Context())
	if claims == nil {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}

	_, err := grpc_clients.TripBreaker.Execute(func() (interface{}, error) {
		ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
		defer cancel()
		ctx = metadata.AppendToOutgoingContext(ctx, "user-id", fmt.Sprintf("%d", claims.UserID))
		_, err := grpc_clients.TripClient.RateTrip(ctx, &pbt.RateTripRequest{TripID: req.TripID, Rating: req.Rating})
		return nil, err
	})
	if err != nil {
		if err == gobreaker.ErrOpenState {
			http.Error(w, "trip service temporarily unavailable", http.StatusServiceUnavailable)
			return
		}
		appLog.Errorw("trip rate", zap.Error(err))
		http.Error(w, "trip service unavailable", http.StatusServiceUnavailable)
		return
	}
	w.WriteHeader(http.StatusOK)
}

func handleStripeWebhook(w http.ResponseWriter, r *http.Request) {
	r.Body = http.MaxBytesReader(w, r.Body, 256<<10)
	body, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, "failed to read request body", http.StatusInternalServerError)
		return
	}
	defer r.Body.Close()

	webhookKey := env.GetString("STRIPE_WEBHOOK_KEY", "")
	if webhookKey == "" {
		appLog.Errorw("STRIPE_WEBHOOK_KEY missing")
		http.Error(w, "webhook key not configured", http.StatusInternalServerError)
		return
	}

	event, err := webhook.ConstructEventWithOptions(
		body,
		r.Header.Get("Stripe-Signature"),
		webhookKey,
		webhook.ConstructEventOptions{IgnoreAPIVersionMismatch: true},
	)
	if err != nil {
		appLog.Warnw("invalid webhook signature", zap.Error(err))
		http.Error(w, "invalid signature", http.StatusBadRequest)
		return
	}

	appLog.Infow("stripe event", "type", event.Type)

	if event.Type != "checkout.session.completed" && event.Type != "checkout.session.async_payment_succeeded" {
		w.WriteHeader(http.StatusOK)
		return
	}

	var session stripe.CheckoutSession
	if err := json.Unmarshal(event.Data.Raw, &session); err != nil {
		appLog.Errorw("parse stripe session", zap.Error(err))
		http.Error(w, "invalid payload", http.StatusBadRequest)
		return
	}

	// delayed methods complete unpaid; async_payment_succeeded follows once the money arrived
	if session.PaymentStatus == stripe.CheckoutSessionPaymentStatusUnpaid {
		appLog.Infow("checkout completed, payment pending", "session", session.ID)
		w.WriteHeader(http.StatusOK)
		return
	}

	// Stripe retries every non-2xx, so the session is marked only after the publish succeeded.
	dedupKey := "drova:webhook:stripe:" + session.ID
	if gatewayRdb != nil {
		seen, err := gatewayRdb.Exists(r.Context(), dedupKey).Result()
		if err != nil {
			// Redis error — fail open to avoid silently dropping payments.
			appLog.Warnw("webhook dedup redis error", zap.Error(err))
		}
		if seen > 0 {
			appLog.Infow("duplicate webhook ignored", "session", session.ID)
			w.WriteHeader(http.StatusOK)
			return
		}
	}

	payload := messaging.PaymentStatusUpdate{
		TripID:          session.Metadata["trip_id"],
		UserID:          session.Metadata["user_id"],
		DriverID:        session.Metadata["driver_id"],
		StripeSessionID: session.ID,
	}
	payloadBytes, err := json.Marshal(payload)
	if err != nil {
		http.Error(w, "marshal failed", http.StatusInternalServerError)
		return
	}

	msg := messaging.KafkaMessage{
		Type:    messaging.TopicPaymentSuccess,
		OwnerID: payload.UserID,
		Data:    payloadBytes,
	}
	msgBytes, err := json.Marshal(msg)
	if err != nil {
		http.Error(w, "marshal envelope failed", http.StatusInternalServerError)
		return
	}

	if err := publishPaymentSuccess(r.Context(), msgBytes); err != nil {
		appLog.Errorw("publish payment success", zap.Error(err))
		http.Error(w, "publish failed", http.StatusInternalServerError)
		return
	}

	if gatewayRdb != nil {
		if err := gatewayRdb.Set(r.Context(), dedupKey, "1", webhookDedupTTL).Err(); err != nil {
			appLog.Warnw("webhook dedup redis error", zap.Error(err))
		}
	}

	appLog.Infow("payment success published", "trip", payload.TripID, "user", payload.UserID)
	w.WriteHeader(http.StatusOK)
}

// ── User handlers (gRPC → HTTP translation) ──────────────────────────────────

func handleRegister(w http.ResponseWriter, r *http.Request) {
	r.Body = http.MaxBytesReader(w, r.Body, 64<<10)
	defer r.Body.Close()

	if gatewayRdb != nil {
		ip := r.Header.Get("X-Forwarded-For")
		if ip == "" {
			ip, _, _ = net.SplitHostPort(r.RemoteAddr)
		}
		key := "rl:register:" + ip
		count, err := gatewayRdb.Incr(r.Context(), key).Result()
		if err == nil {
			if count == 1 {
				gatewayRdb.Expire(r.Context(), key, 15*time.Minute)
			}
			if count > 10 {
				w.Header().Set("Retry-After", "900")
				http.Error(w, "too many registration attempts", http.StatusTooManyRequests)
				return
			}
		}
	}

	var req pbu.RegisterRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "invalid json", http.StatusBadRequest)
		return
	}

	var resp *pbu.RegisterResponse
	_, err := grpc_clients.UserBreaker.Execute(func() (interface{}, error) {
		ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
		defer cancel()
		res, err := grpc_clients.UserClient.Register(ctx, &req)
		if err == nil {
			resp = res
		}
		return nil, err
	})
	if err != nil {
		grpcErrToHTTP(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, map[string]any{
		"id": resp.Id, "email": resp.Email, "role": resp.Role,
		"message": "check your email to activate your account",
	})
}

func handleLogin(w http.ResponseWriter, r *http.Request) {
	userServiceProxy.ServeHTTP(w, r)
}

func handleActivate(w http.ResponseWriter, r *http.Request) {
	tok := r.PathValue("token")
	_, err := grpc_clients.UserBreaker.Execute(func() (interface{}, error) {
		ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
		defer cancel()
		_, err := grpc_clients.UserClient.Activate(ctx, &pbu.ActivateRequest{Token: tok})
		return nil, err
	})
	if err != nil {
		grpcErrToHTTP(w, err)
		return
	}
	http.Redirect(w, r, "/?activated=true", http.StatusSeeOther)
}

func handleGetMe(w http.ResponseWriter, r *http.Request) {
	claims := claimsFromContext(r.Context())
	if claims == nil {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}

	var u *pbu.UserResponse
	_, err := grpc_clients.UserBreaker.Execute(func() (interface{}, error) {
		ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
		defer cancel()
		res, err := grpc_clients.UserClient.GetUser(ctx, &pbu.GetUserRequest{UserId: claims.UserID})
		if err == nil {
			u = res
		}
		return nil, err
	})
	if err != nil {
		grpcErrToHTTP(w, err)
		return
	}
	writeJSON(w, http.StatusOK, u)
}

func handleUpdateProfile(w http.ResponseWriter, r *http.Request) {
	r.Body = http.MaxBytesReader(w, r.Body, 64<<10)
	defer r.Body.Close()

	claims := claimsFromContext(r.Context())
	if claims == nil {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}

	var body struct {
		DisplayName string `json:"display_name"`
		AvatarURL   string `json:"avatar_url"`
		Phone       string `json:"phone"`
		Address     string `json:"address"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		http.Error(w, "invalid json", http.StatusBadRequest)
		return
	}

	var u *pbu.UserResponse
	_, profErr := grpc_clients.UserBreaker.Execute(func() (interface{}, error) {
		ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
		defer cancel()
		res, err := grpc_clients.UserClient.UpdateProfile(ctx, &pbu.UpdateProfileRequest{
			UserId:      claims.UserID,
			DisplayName: body.DisplayName,
			AvatarUrl:   body.AvatarURL,
			Phone:       body.Phone,
			Address:     body.Address,
		})
		if err == nil {
			u = res
		}
		return nil, err
	})
	if profErr != nil {
		grpcErrToHTTP(w, profErr)
		return
	}
	writeJSON(w, http.StatusOK, u)
}

func handleLogout(w http.ResponseWriter, r *http.Request) {
	userServiceProxy.ServeHTTP(w, r)
}

func grpcErrToHTTP(w http.ResponseWriter, err error) {
	if err == gobreaker.ErrOpenState {
		http.Error(w, "user service temporarily unavailable", http.StatusServiceUnavailable)
		return
	}
	st, _ := status.FromError(err)
	switch st.Code() {
	case codes.AlreadyExists:
		http.Error(w, st.Message(), http.StatusConflict)
	case codes.NotFound:
		http.Error(w, st.Message(), http.StatusNotFound)
	case codes.Unauthenticated:
		http.Error(w, st.Message(), http.StatusUnauthorized)
	case codes.InvalidArgument:
		http.Error(w, st.Message(), http.StatusBadRequest)
	default:
		appLog.Errorw("user grpc error", "code", st.Code(), "msg", st.Message())
		http.Error(w, "internal error", http.StatusInternalServerError)
	}
}
