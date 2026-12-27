package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"drova/shared/env"
	"drova/shared/logger"
	"drova/shared/tracing"

	"github.com/golang-jwt/jwt/v5"
	"github.com/gorilla/websocket"
	"github.com/redis/go-redis/extra/redisotel/v9"
	"github.com/redis/go-redis/v9"
	_ "go.uber.org/automaxprocs"
	"go.uber.org/zap"
)

var appLog *zap.SugaredLogger
var jwtSecret []byte
var rooms *RoomManager
var store *MessageStore
var chatRdb *redis.Client
var chatAllowedOrigin = env.GetString("CORS_ALLOWED_ORIGIN", "")

// same rule as the api-gateway: outside development only the single-use ticket counts
var wsRequireTicket = env.GetString("ENVIRONMENT", "development") != "development"

const (
	wsPingInterval = 30 * time.Second
	wsPongWait     = 120 * time.Second
	wsReadLimit    = 64 << 10
)

var upgrader = websocket.Upgrader{
	CheckOrigin: func(r *http.Request) bool {
		if chatAllowedOrigin == "" {
			return true // dev: no origin restriction
		}
		return r.Header.Get("Origin") == chatAllowedOrigin
	},
}

func main() {
	envStr := env.GetString("ENVIRONMENT", "development")

	stopTracer, tracerErr := tracing.InitTracer(tracing.Config{
		ServiceName:           "chat-service",
		Environment:           envStr,
		OtelCollectorEndpoint: env.GetString("OTEL_COLLECTOR_ENDPOINT", ""),
	})
	defer stopTracer(context.Background())

	appLog = logger.New(envStr, "chat-service")
	defer appLog.Sync()
	tracing.StartPprofServer(appLog, ":6060")

	if tracerErr != nil {
		appLog.Warnw("tracing init failed", zap.Error(tracerErr))
	}

	jwtSecret = []byte(env.GetString("JWT_SECRET", ""))
	if len(jwtSecret) < 32 {
		appLog.Fatalw("JWT_SECRET must be at least 32 characters")
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var err error
	store, err = NewMessageStore(ctx, env.GetString("MONGO_URI", "mongodb://localhost:27017"))
	if err != nil {
		appLog.Fatalw("mongodb connect failed", zap.Error(err))
	}
	defer store.Close()

	rdb := redis.NewClient(&redis.Options{
		Addr:     env.GetString("REDIS_URL", "redis:6379"),
		Password: env.GetString("REDIS_PASSWORD", ""),
	})
	if err := redisotel.InstrumentTracing(rdb, redisotel.WithDBStatement(false)); err != nil {
		appLog.Warnw("redis tracing instrumentation failed", zap.Error(err))
	}
	if err = rdb.Ping(ctx).Err(); err != nil {
		appLog.Fatalw("redis connect failed", zap.Error(err))
	}
	defer rdb.Close()
	chatRdb = rdb

	rooms = NewRoomManager(rdb)

	mux := http.NewServeMux()
	mux.Handle("/ws/chat", tracing.WrapHandlerFunc(handleChat, "WS /ws/chat"))
	mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusOK) })
	mux.HandleFunc("/readyz", func(w http.ResponseWriter, r *http.Request) {
		pingCtx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		if err := rdb.Ping(pingCtx).Err(); err != nil {
			http.Error(w, "redis: "+err.Error(), http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	})

	addr := env.GetString("HTTP_ADDR", ":8084")
	srv := &http.Server{
		Addr:              addr,
		Handler:           tracing.WrapHandler(mux, "chat-service"),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       120 * time.Second,
	}

	serverErrors := make(chan error, 1)
	go func() {
		appLog.Infow("chat-service ready", "addr", addr)
		serverErrors <- srv.ListenAndServe()
	}()

	shutdown := make(chan os.Signal, 1)
	signal.Notify(shutdown, os.Interrupt, syscall.SIGTERM)

	select {
	case err := <-serverErrors:
		appLog.Errorw("server error", zap.Error(err))
	case sig := <-shutdown:
		appLog.Infow("shutting down", "signal", sig)
		cancel()
		shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer shutdownCancel()
		if err := srv.Shutdown(shutdownCtx); err != nil {
			appLog.Errorw("server shutdown error", zap.Error(err))
		}
	}
}

func parseToken(tokenStr string) (userID, role, jti string, err error) {
	token, err := jwt.Parse(tokenStr, func(t *jwt.Token) (any, error) {
		if _, ok := t.Method.(*jwt.SigningMethodHMAC); !ok {
			return nil, fmt.Errorf("unexpected signing method")
		}
		return jwtSecret, nil
	}, jwt.WithValidMethods([]string{"HS256"}), jwt.WithExpirationRequired())
	if err != nil {
		return "", "", "", err
	}
	claims, ok := token.Claims.(jwt.MapClaims)
	if !ok {
		return "", "", "", fmt.Errorf("invalid claims")
	}
	if uidFloat, ok := claims["uid"].(float64); ok {
		userID = fmt.Sprintf("%d", int64(uidFloat))
	}
	role, _ = claims["role"].(string)
	jti, _ = claims["jti"].(string)
	return userID, role, jti, nil
}

// revoked reports whether the token behind jti was logged out.
func revoked(ctx context.Context, jti string) bool {
	if chatRdb == nil || jti == "" {
		return false
	}
	n, err := chatRdb.Exists(ctx, "jti:revoked:"+jti).Result()
	return err == nil && n > 0
}

func handleChat(w http.ResponseWriter, r *http.Request) {
	var userID, role, jti string
	if ticket := r.URL.Query().Get("ticket"); ticket != "" && chatRdb != nil {
		val, err := chatRdb.GetDel(r.Context(), "wstkt:"+ticket).Result()
		if err == nil {
			parts := strings.SplitN(val, "|", 3)
			if len(parts) >= 2 {
				userID = parts[0]
				role = parts[1]
			}
			if len(parts) == 3 {
				jti = parts[2]
			}
		}
	}
	if userID == "" && !wsRequireTicket {
		userID, role, jti, _ = parseToken(r.URL.Query().Get("token"))
	}
	if userID == "" || revoked(r.Context(), jti) {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}

	tripID := r.URL.Query().Get("tripID")
	if tripID == "" {
		http.Error(w, "tripID required", http.StatusBadRequest)
		return
	}
	if len(tripID) > 64 || strings.ContainsAny(tripID, "\n\r\t $") {
		http.Error(w, "invalid tripID", http.StatusBadRequest)
		return
	}
	senderName := strings.TrimSpace(r.URL.Query().Get("name"))
	if senderName == "" {
		senderName = role
	}
	senderName = strings.ReplaceAll(strings.ReplaceAll(senderName, "\n", " "), "\r", " ")
	role = strings.ReplaceAll(strings.ReplaceAll(role, "\n", " "), "\r", " ")

	// IDOR guard: only the trip's rider or driver may open its chat. The gateway records
	// both participants in Redis on driver_assigned; anyone else is rejected pre-upgrade.
	if chatRdb != nil {
		member, err := chatRdb.SIsMember(r.Context(), "chat:participants:"+tripID, userID).Result()
		if err != nil {
			appLog.Warnw("chat participant check", "trip", logger.Clean(tripID), zap.Error(err))
			http.Error(w, "forbidden", http.StatusForbidden)
			return
		}
		if !member {
			http.Error(w, "forbidden: not a trip participant", http.StatusForbidden)
			return
		}
	}

	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		appLog.Warnw("ws upgrade failed", zap.Error(err))
		return
	}
	defer conn.Close()

	conn.SetReadLimit(wsReadLimit)
	conn.SetReadDeadline(time.Now().Add(wsPongWait))
	conn.SetPongHandler(func(string) error {
		conn.SetReadDeadline(time.Now().Add(wsPongWait))
		return nil
	})

	room := rooms.Join(tripID, role, conn)
	defer rooms.Leave(tripID, role, conn)

	history, err := store.GetMessages(r.Context(), tripID, 50)
	if err == nil && len(history) > 0 {
		data, _ := json.Marshal(map[string]any{"type": "history", "messages": history})
		if err := room.send(conn, data); err != nil {
			appLog.Warnw("send history failed", "trip", logger.Clean(tripID), zap.Error(err))
			return
		}
	}

	go func() {
		ticker := time.NewTicker(wsPingInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				if err := conn.WriteControl(websocket.PingMessage, nil, time.Now().Add(10*time.Second)); err != nil {
					return
				}
			case <-r.Context().Done():
				return
			}
		}
	}()

	appLog.Infow("chat connected", "trip", logger.Clean(tripID), "user", logger.Clean(userID), "role", logger.Clean(role), "name", logger.Clean(senderName))

	for {
		_, raw, err := conn.ReadMessage()
		if err != nil {
			break
		}

		var incoming struct {
			Type      string `json:"type"`
			Content   string `json:"content"`
			MessageID string `json:"message_id"`
		}
		if err := json.Unmarshal(raw, &incoming); err != nil {
			continue
		}

		switch incoming.Type {
		case "read":
			if _, err := store.MarkAllRead(r.Context(), tripID, userID); err != nil {
				appLog.Warnw("mark read failed", zap.Error(err))
				continue
			}
			receipt, _ := json.Marshal(map[string]any{
				"type":        "read_receipt",
				"reader_id":   userID,
				"reader_role": role,
			})
			if err := rooms.Publish(r.Context(), tripID, receipt); err != nil {
				appLog.Warnw("redis publish read_receipt failed", zap.Error(err))
			}

		case "delete":
			if incoming.MessageID == "" {
				continue
			}
			if _, err := store.SoftDelete(r.Context(), incoming.MessageID, userID); err != nil {
				appLog.Warnw("soft delete failed", zap.Error(err))
				continue
			}
			deleted, _ := json.Marshal(map[string]any{
				"type":       "message_deleted",
				"message_id": incoming.MessageID,
			})
			if err := rooms.Publish(r.Context(), tripID, deleted); err != nil {
				appLog.Warnw("redis publish message_deleted failed", zap.Error(err))
			}

		default:
			content := strings.TrimSpace(incoming.Content)
			if content == "" {
				continue
			}
			msg, err := store.Save(r.Context(), tripID, userID, role, senderName, content)
			if err != nil {
				appLog.Warnw("save message failed", zap.Error(err))
				continue
			}
			data, _ := json.Marshal(msg)
			if err := rooms.Publish(r.Context(), tripID, data); err != nil {
				appLog.Warnw("redis publish failed", zap.Error(err))
			}
		}
	}

	appLog.Infow("chat disconnected", "trip", logger.Clean(tripID), "user", logger.Clean(userID), "role", logger.Clean(role))
}
