package main

import (
	"bytes"
	"context"
	"encoding/binary"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/gorilla/websocket"
	"github.com/redis/go-redis/v9"
	"go.mongodb.org/mongo-driver/bson"
	"go.uber.org/zap"
)

// gateListener holds back the history frame until release is closed.
type gateListener struct {
	net.Listener
	hit, release chan struct{}
}

func (l *gateListener) Accept() (net.Conn, error) {
	c, err := l.Listener.Accept()
	return &gateConn{Conn: c, l: l}, err
}

type gateConn struct {
	net.Conn
	l *gateListener
}

func (c *gateConn) Write(p []byte) (int, error) {
	if bytes.Contains(p, []byte(`"history"`)) {
		close(c.l.hit)
		<-c.l.release
	}
	return c.Conn.Write(p)
}

// useFakeMongo points store at a server that answers every command with docs as cursor.
func useFakeMongo(t *testing.T, docs ...any) {
	t.Helper()
	body, err := bson.Marshal(bson.M{"ok": 1, "isWritablePrimary": true, "maxWireVersion": 17,
		"cursor": bson.M{"id": int64(0), "ns": "drova.messages", "firstBatch": append(bson.A{}, docs...)}})
	if err != nil {
		t.Fatal(err)
	}
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { l.Close() })
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			go serveFakeMongo(c, body)
		}
	}()
	store, err = NewMessageStore(context.Background(), "mongodb://"+l.Addr().String()+"/?directConnection=true")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(store.Close)
}

func serveFakeMongo(c net.Conn, body []byte) {
	defer c.Close()
	le := binary.LittleEndian
	for {
		head := make([]byte, 16)
		if _, err := io.ReadFull(c, head); err != nil {
			return
		}
		if _, err := io.CopyN(io.Discard, c, int64(le.Uint32(head))-16); err != nil {
			return
		}
		opcode, prefix := uint32(2013), make([]byte, 5) // OP_MSG: flags, section kind
		if le.Uint32(head[12:]) == 2004 {               // OP_QUERY handshake wants OP_REPLY
			opcode, prefix = 1, make([]byte, 20)
			le.PutUint32(prefix[16:], 1) // numberReturned
		}
		reply := le.AppendUint32(nil, uint32(16+len(prefix)+len(body)))
		reply = le.AppendUint32(reply, 1)
		reply = append(reply, head[4:8]...) // responseTo
		reply = le.AppendUint32(reply, opcode)
		reply = append(append(reply, prefix...), body...)
		if _, err := c.Write(reply); err != nil {
			return
		}
	}
}

func setupChat(t *testing.T) *miniredis.Miniredis {
	t.Helper()
	mr := miniredis.RunT(t)
	chatRdb = redis.NewClient(&redis.Options{Addr: mr.Addr()})
	rooms = NewRoomManager(chatRdb)
	appLog = zap.NewNop().Sugar()
	if _, err := mr.SAdd("chat:participants:trip1", "1"); err != nil {
		t.Fatal(err)
	}
	for _, ticket := range []string{"t1", "t2"} {
		if err := mr.Set("wstkt:"+ticket, "1|rider"); err != nil {
			t.Fatal(err)
		}
	}
	return mr
}

// chatHandler makes the test wait for handlers before the next one replaces the globals.
func chatHandler(t *testing.T) (http.Handler, <-chan struct{}) {
	gone := make(chan struct{}, 2)
	var wg sync.WaitGroup
	t.Cleanup(wg.Wait) // runs after the client sockets are closed
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		wg.Add(1)
		defer wg.Done()
		handleChat(w, r)
		gone <- struct{}{}
	}), gone
}

func dialChat(t *testing.T, srv *httptest.Server, ticket string) *websocket.Conn {
	t.Helper()
	url := "ws" + strings.TrimPrefix(srv.URL, "http") + "/ws/chat?tripID=trip1&ticket=" + ticket
	c, _, err := websocket.DefaultDialer.Dial(url, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	_ = c.SetReadDeadline(time.Now().Add(3 * time.Second))
	return c
}

func waitSubscribed(t *testing.T, mr *miniredis.Miniredis) {
	t.Helper()
	for deadline := time.Now().Add(3 * time.Second); mr.PubSubNumSub("chat:trip1")["chat:trip1"] == 0; {
		if time.Now().After(deadline) {
			t.Fatal("room never subscribed")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestHandleChat_HistoryAndBroadcastShareWriteLock(t *testing.T) {
	setupChat(t)
	useFakeMongo(t, bson.M{"content": "old"})

	gate := &gateListener{hit: make(chan struct{}), release: make(chan struct{})}
	handler, _ := chatHandler(t)
	srv := httptest.NewUnstartedServer(handler)
	gate.Listener, srv.Listener = srv.Listener, gate
	srv.Start()
	defer srv.Close()

	client := dialChat(t, srv, "t1")
	<-gate.hit

	rooms.mu.Lock()
	room := rooms.rooms["trip1"]
	rooms.mu.Unlock()
	done := make(chan struct{})
	go func() {
		room.broadcast([]byte(`{"content":"live"}`))
		close(done)
	}()
	select {
	case <-done:
		t.Error("broadcast wrote while the history write was still running")
	case <-time.After(200 * time.Millisecond):
	}
	close(gate.release)
	<-done

	for _, want := range []string{`"old"`, `"live"`} {
		_, data, err := client.ReadMessage()
		if err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(string(data), want) {
			t.Errorf("got %s, want %s", data, want)
		}
	}
}

func TestHandleChat_ReconnectSurvivesOldSocketClosing(t *testing.T) {
	mr := setupChat(t)
	useFakeMongo(t)

	handler, gone := chatHandler(t)
	srv := httptest.NewServer(handler)
	defer srv.Close()

	old := dialChat(t, srv, "t1")
	waitSubscribed(t, mr)
	fresh := dialChat(t, srv, "t2")

	// a pong means the second handler has joined and is reading
	got, pong := make(chan string, 1), make(chan struct{}, 1)
	fresh.SetPongHandler(func(string) error { pong <- struct{}{}; return nil })
	go func() {
		if _, data, err := fresh.ReadMessage(); err == nil {
			got <- string(data)
		}
	}()
	if err := fresh.WriteControl(websocket.PingMessage, nil, time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	<-pong

	old.Close()
	<-gone

	if err := rooms.Publish(context.Background(), "trip1", []byte(`"live"`)); err != nil {
		t.Fatal(err)
	}
	select {
	case <-got:
	case <-time.After(2 * time.Second):
		t.Error("new socket no longer receives messages")
	}
}

func TestRoomManager_JoinNeverLandsInDroppedRoom(t *testing.T) {
	mr := miniredis.RunT(t)
	m := NewRoomManager(redis.NewClient(&redis.Options{Addr: mr.Addr()}))

	var wg sync.WaitGroup
	for _, role := range []string{"rider", "driver"} {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 2000 {
				conn := new(websocket.Conn)
				room := m.Join("trip1", role, conn)
				m.mu.Lock()
				live := m.rooms["trip1"]
				m.mu.Unlock()
				if live != room {
					t.Error("joined room was dropped from the manager")
					return
				}
				m.Leave("trip1", role, conn)
			}
		}()
	}
	wg.Wait()
}
