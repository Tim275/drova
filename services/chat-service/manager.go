package main

import (
	"context"
	"sync"
	"time"

	"github.com/gorilla/websocket"
	"github.com/redis/go-redis/v9"
)

const wsWriteWait = 10 * time.Second

type Room struct {
	mu    sync.Mutex
	conns map[string]*websocket.Conn // "rider" | "driver"
	users int                        // guarded by RoomManager.mu
}

func newRoom() *Room {
	return &Room{conns: make(map[string]*websocket.Conn)}
}

func (r *Room) join(role string, conn *websocket.Conn) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.conns[role] = conn
}

func (r *Room) leave(role string, conn *websocket.Conn) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.conns[role] == conn { // a reconnect may have replaced it
		delete(r.conns, role)
	}
}

func (r *Room) send(conn *websocket.Conn, data []byte) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	return writeText(conn, data)
}

// writeText needs Room.mu held: gorilla allows one writer at a time.
func writeText(conn *websocket.Conn, data []byte) error {
	conn.SetWriteDeadline(time.Now().Add(wsWriteWait))
	return conn.WriteMessage(websocket.TextMessage, data)
}

func (r *Room) broadcast(data []byte) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for role, conn := range r.conns {
		if err := writeText(conn, data); err != nil {
			delete(r.conns, role)
			conn.Close() // client reconnects
		}
	}
}

type RoomManager struct {
	mu      sync.Mutex
	rooms   map[string]*Room
	cancels map[string]context.CancelFunc
	rdb     *redis.Client
}

func NewRoomManager(rdb *redis.Client) *RoomManager {
	return &RoomManager{
		rooms:   make(map[string]*Room),
		cancels: make(map[string]context.CancelFunc),
		rdb:     rdb,
	}
}

func (m *RoomManager) Join(tripID, role string, conn *websocket.Conn) *Room {
	m.mu.Lock()
	room, ok := m.rooms[tripID]
	if !ok {
		room = newRoom()
		m.rooms[tripID] = room
		ctx, cancel := context.WithCancel(context.Background()) //nolint:gosec
		m.cancels[tripID] = cancel
		go m.subscribeRoom(ctx, tripID, room)
	}
	room.users++
	m.mu.Unlock()

	room.join(role, conn)
	return room
}

func (m *RoomManager) Leave(tripID, role string, conn *websocket.Conn) {
	m.mu.Lock()
	room, ok := m.rooms[tripID]
	m.mu.Unlock()
	if !ok {
		return
	}

	room.leave(role, conn)

	m.mu.Lock()
	defer m.mu.Unlock()
	room.users--
	if room.users == 0 {
		if cancel, ok := m.cancels[tripID]; ok {
			cancel()
			delete(m.cancels, tripID)
		}
		delete(m.rooms, tripID)
	}
}

func (m *RoomManager) Publish(ctx context.Context, tripID string, data []byte) error {
	return m.rdb.Publish(ctx, "chat:"+tripID, data).Err()
}

func (m *RoomManager) subscribeRoom(ctx context.Context, tripID string, room *Room) {
	sub := m.rdb.Subscribe(ctx, "chat:"+tripID)
	defer sub.Close()

	ch := sub.Channel()
	for {
		select {
		case msg, ok := <-ch:
			if !ok {
				return
			}
			room.broadcast([]byte(msg.Payload))
		case <-ctx.Done():
			return
		}
	}
}
