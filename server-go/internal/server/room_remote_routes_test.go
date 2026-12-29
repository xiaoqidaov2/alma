package server

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/yetone/alma/server-go/internal/mobilerelay"
	"github.com/yetone/alma/server-go/internal/roomremote"
	"github.com/yetone/alma/server-go/internal/router"
)

func callRemoteRoute(t *testing.T, reg *router.Registry, method, path string, body any) *httptest.ResponseRecorder {
	t.Helper()
	var raw []byte
	if body != nil {
		raw, _ = json.Marshal(body)
	}
	req := httptest.NewRequest(method, "http://127.0.0.1"+path, bytes.NewReader(raw))
	rt := reg.Lookup(req)
	if rt == nil {
		t.Fatalf("route %s %s not registered", method, path)
	}
	rr := httptest.NewRecorder()
	if err := rt.Handler(rr, req, raw, false); err != nil {
		t.Fatalf("%s %s handler: %v", method, path, err)
	}
	return rr
}

func TestRoomRemoteRoutesCreateListRevokeAndMessages(t *testing.T) {
	ctx := context.Background()
	s, _ := newRemoteTestServer(t)
	reg := router.New("all")
	s.registerRoomRemoteRoutes(reg)
	s.registerRoomMessageRoutes(reg)

	rr := callRemoteRoute(t, reg, http.MethodPost, "/api/rooms/room-1/remote-connections", map[string]any{"label": "company", "ttlSeconds": 3600})
	if rr.Code != http.StatusOK {
		t.Fatalf("create connection status %d: %s", rr.Code, rr.Body.String())
	}
	var created roomremote.CreatedConnection
	if err := json.Unmarshal(rr.Body.Bytes(), &created); err != nil {
		t.Fatal(err)
	}
	if created.ID == "" || !strings.HasPrefix(created.Link, "alma-room://join?") || created.Status != "active" {
		t.Fatalf("created = %+v", created)
	}
	rr = callRemoteRoute(t, reg, http.MethodGet, "/api/rooms/room-1/remote-connections", nil)
	if rr.Code != http.StatusOK || !strings.Contains(rr.Body.String(), created.ID) {
		t.Fatalf("list status %d: %s", rr.Code, rr.Body.String())
	}
	rr = callRemoteRoute(t, reg, http.MethodPost, "/api/rooms/room-1/remote-connections/"+created.ID+"/revoke", nil)
	if rr.Code != http.StatusOK || !strings.Contains(rr.Body.String(), `"status":"revoked"`) {
		t.Fatalf("revoke status %d: %s", rr.Code, rr.Body.String())
	}

	// Phone/API dispatch entry persists a human message and returns its id.
	rr = callRemoteRoute(t, reg, http.MethodPost, "/api/rooms/room-1/messages", map[string]any{"text": "@dev 跑测试"})
	if rr.Code != http.StatusOK {
		t.Fatalf("messages status %d: %s", rr.Code, rr.Body.String())
	}
	var sent struct {
		OK        bool   `json:"ok"`
		MessageID string `json:"messageId"`
	}
	if err := json.Unmarshal(rr.Body.Bytes(), &sent); err != nil || !sent.OK || sent.MessageID == "" {
		t.Fatalf("messages body = %s, %v", rr.Body.String(), err)
	}
	var n int
	if err := s.DB().QueryRowContext(ctx, `SELECT COUNT(*) FROM chat_messages WHERE thread_id = 'room-1' AND id = ?`, sent.MessageID).Scan(&n); err != nil || n != 1 {
		t.Fatalf("saved user row count = %d, %v", n, err)
	}
}

func TestRoomRemoteIncomingTurnDedupsRequestID(t *testing.T) {
	s, peer := newRemoteTestServer(t)
	var calls atomic.Int32
	started := make(chan struct{}, 1)
	release := make(chan struct{})
	s.Remote.queue = roomremote.NewTurnQueue(roomremote.TurnQueueConfig{
		LeaseTTL: time.Second,
		Execute: func(ctx context.Context, req roomremote.TurnRequest) (roomremote.TurnResult, error) {
			calls.Add(1)
			select {
			case started <- struct{}{}:
			default:
			}
			<-release
			return roomremote.TurnResult{OK: true, Text: "once"}, nil
		},
	})
	raw, err := roomremote.EncodePeer(roomremote.TurnRequest{
		V: roomremote.ProtocolVersion, Kind: roomremote.KindRoomTurn, RequestID: "same-id",
		RoomID: "room-1", BotID: "dev-1", UserText: "work",
	})
	if err != nil {
		t.Fatal(err)
	}
	pf := mobilerelay.PeerFrame{From: "company-device", Device: "company-pc", S: string(raw)}
	s.Remote.handleIncomingTurn(pf, raw)
	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("turn did not start")
	}
	// Duplicate request ID while the turn is active: no second execution.
	s.Remote.handleIncomingTurn(pf, raw)
	close(release)
	// Turn-acks precede results now; wait for the result frame itself.
	waitForCondition(t, 2*time.Second, func() bool {
		for _, f := range peer.sentFrames() {
			if strings.Contains(f.payload, roomremote.KindRoomTurnResult) {
				return true
			}
		}
		return false
	})
	if calls.Load() != 1 {
		t.Fatalf("executions = %d, want 1", calls.Load())
	}
	var res roomremote.TurnResult
	for _, f := range peer.sentFrames() {
		if strings.Contains(f.payload, roomremote.KindRoomTurnResult) {
			if err := roomremote.DecodePeer([]byte(f.payload), &res); err != nil {
				t.Fatal(err)
			}
		}
	}
	if !res.OK || res.RequestID != "same-id" || res.Text != "once" {
		t.Fatalf("result = %+v", res)
	}
	// Duplicate after completion returns the cached result without running again.
	s.Remote.handleIncomingTurn(pf, raw)
	waitForCondition(t, 2*time.Second, func() bool { return len(peer.sentFrames()) >= 4 })
	if calls.Load() != 1 {
		t.Fatalf("cached duplicate re-ran: %d", calls.Load())
	}
}

func TestRoomRemoteMemberRoutes(t *testing.T) {
	ctx := context.Background()
	s, _ := newRemoteTestServer(t)
	reg := router.New("all")
	s.registerRoomRemoteRoutes(reg)
	rr := callRemoteRoute(t, reg, http.MethodPost, "/api/rooms/room-1/remote-members", map[string]any{
		"deviceId": "company-device", "deviceName": "company-pc", "botId": "dev-1", "slug": "developer", "name": "Company Dev",
	})
	if rr.Code != http.StatusOK || !strings.Contains(rr.Body.String(), `"deviceName":"company-pc"`) {
		t.Fatalf("add member status %d: %s", rr.Code, rr.Body.String())
	}
	room, _ := s.Bots.GetRoom(ctx, "room-1")
	if room == nil || len(room.Members) != 1 || room.Members[0].MemberKey != "company-device:dev-1" {
		t.Fatalf("room = %+v", room)
	}
	rr = callRemoteRoute(t, reg, http.MethodDelete, "/api/rooms/room-1/remote-members/company-device/dev-1", nil)
	if rr.Code != http.StatusOK {
		t.Fatalf("delete member status %d: %s", rr.Code, rr.Body.String())
	}
	room, _ = s.Bots.GetRoom(ctx, "room-1")
	if room == nil || len(room.Members) != 0 {
		t.Fatalf("room after delete = %+v", room)
	}
}
