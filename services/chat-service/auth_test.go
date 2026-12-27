package main

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
)

func TestHandleChat_Auth(t *testing.T) {
	mr := setupChat(t)
	jwtSecret = []byte("0123456789abcdef0123456789abcdef")
	prev := wsRequireTicket
	t.Cleanup(func() { wsRequireTicket = prev })

	token, err := jwt.NewWithClaims(jwt.SigningMethodHS256, jwt.MapClaims{
		"uid": 1, "role": "rider", "jti": "live", "exp": time.Now().Add(time.Hour).Unix(),
	}).SignedString(jwtSecret)
	if err != nil {
		t.Fatal(err)
	}
	for _, kv := range [][2]string{{"wstkt:gone", "1|rider|out"}, {"jti:revoked:out", "1"}} {
		if err := mr.Set(kv[0], kv[1]); err != nil {
			t.Fatal(err)
		}
	}

	// a plain GET never upgrades, so anything but 401 means auth let it through
	tests := []struct {
		name          string
		query         string
		requireTicket bool
		revokeToken   bool
		wantDenied    bool
	}{
		{"dev token", "token=" + token, false, false, false},
		{"token outside dev", "token=" + token, true, false, true},
		{"logged-out token", "token=" + token, false, true, true},
		{"ticket of a logged-out session", "ticket=gone", true, false, true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			wsRequireTicket = tc.requireTicket
			mr.Del("jti:revoked:live")
			if tc.revokeToken {
				if err := mr.Set("jti:revoked:live", "1"); err != nil {
					t.Fatal(err)
				}
			}
			w := httptest.NewRecorder()
			handleChat(w, httptest.NewRequest(http.MethodGet, "/ws/chat?tripID=trip1&"+tc.query, nil))
			if denied := w.Code == http.StatusUnauthorized; denied != tc.wantDenied {
				t.Errorf("status %d, want denied=%v", w.Code, tc.wantDenied)
			}
		})
	}
}
