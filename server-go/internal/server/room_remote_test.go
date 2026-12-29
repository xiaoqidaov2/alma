package server

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/yetone/alma/server-go/internal/bots"
	"github.com/yetone/alma/server-go/internal/mobilerelay"
	"github.com/yetone/alma/server-go/internal/roomremote"
)

type sentPeer struct {
	to, id, payload string
}

type fakeRoomPeer struct {
	mu       sync.Mutex
	sent     []sentPeer
	offline  bool
	onSend   func(to, id, payload string) error
	deviceID string
	name     string
	url      string
	agents   []mobilerelay.PresenceAgent
}

func (f *fakeRoomPeer) SendPeer(ctx context.Context, to, id, payload string) error {
	if f.offline {
		return mobilerelay.ErrPeerOffline
	}
	f.mu.Lock()
	f.sent = append(f.sent, sentPeer{to: to, id: id, payload: payload})
	fn := f.onSend
	f.mu.Unlock()
	if fn != nil {
		return fn(to, id, payload)
	}
	return nil
}

func (f *fakeRoomPeer) DeviceID() string    { return f.deviceID }
func (f *fakeRoomPeer) DeviceLabel() string { return f.name }
func (f *fakeRoomPeer) ServerURL() string   { return f.url }
func (f *fakeRoomPeer) Presence(ctx context.Context) ([]mobilerelay.PresenceAgent, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]mobilerelay.PresenceAgent(nil), f.agents...), nil
}

func (f *fakeRoomPeer) sentFrames() []sentPeer {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]sentPeer(nil), f.sent...)
}

func newRemoteTestServer(t *testing.T) (*Server, *fakeRoomPeer) {
	t.Helper()
	ctx := context.Background()
	db, dir := openBotsServerTestDB(t)
	reg := bots.NewRegistry(func() *sql.DB { return db }, dir)
	orch := bots.NewOrchestrator(reg)
	s := &Server{cfg: Config{DataDir: dir}, db: db, Bots: orch}
	svc := newRoomRemoteService(s)
	peer := &fakeRoomPeer{deviceID: "host-device", name: "cloud-pc", url: "wss://relay.test"}
	svc.setPeer(peer)
	svc.attach()
	s.Remote = svc
	if _, err := db.ExecContext(ctx, `
		INSERT INTO chat_threads (id, title, created_at, updated_at) VALUES ('room-1', 'Cloud Room', '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z');
		INSERT INTO bot_rooms (thread_id, title, mode, created_at, updated_at) VALUES ('room-1', 'Cloud Room', 'group', '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z');
	`); err != nil {
		t.Fatalf("seed room: %v", err)
	}
	return s, peer
}

func joinPayload(t *testing.T, reqID, code string) string {
	t.Helper()
	raw, err := roomremote.EncodePeer(roomremote.JoinRequest{
		V: roomremote.ProtocolVersion, Kind: roomremote.KindRoomJoin, RequestID: reqID,
		Code: code, RoomID: "room-1", DeviceName: "company-pc",
		Bots: []roomremote.RemoteBot{{BotID: "dev-1", Slug: "developer", Name: "Company Dev", Enabled: true}},
	})
	if err != nil {
		t.Fatal(err)
	}
	return string(raw)
}

func TestRoomRemoteAccessConnectionJoinExpiryAndRevoke(t *testing.T) {
	ctx := context.Background()
	s, peer := newRemoteTestServer(t)
	created, err := s.Remote.CreateConnection(ctx, "room-1", "company link", time.Hour)
	if err != nil {
		t.Fatalf("CreateConnection: %v", err)
	}
	link, err := roomremote.ParseJoinLink(created.Link)
	if err != nil {
		t.Fatal(err)
	}
	if link.HostDeviceID != "host-device" || link.RelayURL != "wss://relay.test" || link.RoomThreadID != "room-1" {
		t.Fatalf("link = %+v", link)
	}
	// Valid join: relay-derived From becomes the remote device ID.
	s.Remote.handlePeer(mobilerelay.PeerFrame{From: "company-device", Device: "company-pc", S: joinPayload(t, "j1", link.Code)})
	frames := peer.sentFrames()
	if len(frames) != 1 {
		t.Fatalf("sent frames = %d, want 1", len(frames))
	}
	var res roomremote.JoinResult
	if err := roomremote.DecodePeer([]byte(frames[0].payload), &res); err != nil {
		t.Fatal(err)
	}
	if !res.OK || res.RoomThreadID != "room-1" || len(res.Members) != 1 || res.Members[0].MemberKey != "company-device:dev-1" {
		t.Fatalf("join result = %+v", res)
	}
	room, err := s.Bots.GetRoom(ctx, "room-1")
	if err != nil || room == nil || len(room.Members) != 1 || !room.Members[0].Remote ||
		room.Members[0].DeviceID != "company-device" || room.Members[0].DeviceName != "company-pc" {
		t.Fatalf("room after join = %+v, %v", room, err)
	}
	list, _ := s.Remote.ListConnections(ctx, "room-1")
	if len(list) != 1 || list[0].UsedByDeviceID == nil || *list[0].UsedByDeviceID != "company-device" {
		t.Fatalf("connections = %+v", list)
	}

	// Expired connection is rejected.
	expired, err := s.Remote.CreateConnection(ctx, "room-1", "expired", time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	expLink, _ := roomremote.ParseJoinLink(expired.Link)
	if _, err := s.DB().ExecContext(ctx, `UPDATE bot_room_connections SET expires_at = '2020-01-01T00:00:00Z' WHERE id = ?`, expired.ID); err != nil {
		t.Fatal(err)
	}
	peer.sent = nil
	s.Remote.handlePeer(mobilerelay.PeerFrame{From: "other-device", Device: "other", S: joinPayload(t, "j2", expLink.Code)})
	if frames := peer.sentFrames(); len(frames) != 1 || !strings.Contains(frames[0].payload, "expired") || !strings.Contains(frames[0].payload, `"ok":false`) {
		t.Fatalf("expired reply = %+v", frames)
	}

	// Revoked connection is rejected before expiry.
	rev, err := s.Remote.CreateConnection(ctx, "room-1", "revoked", time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	revLink, _ := roomremote.ParseJoinLink(rev.Link)
	if _, err := s.Remote.RevokeConnection(ctx, "room-1", rev.ID); err != nil {
		t.Fatal(err)
	}
	peer.sent = nil
	s.Remote.handlePeer(mobilerelay.PeerFrame{From: "third-device", Device: "third", S: joinPayload(t, "j3", revLink.Code)})
	if frames := peer.sentFrames(); len(frames) != 1 || !strings.Contains(frames[0].payload, "revoked") || !strings.Contains(frames[0].payload, `"ok":false`) {
		t.Fatalf("revoked reply = %+v", frames)
	}
}

func TestRoomRemoteJoinConnectionOfflineAndSuccess(t *testing.T) {
	ctx := context.Background()
	s, _ := newRemoteTestServer(t)
	created, err := s.Remote.CreateConnection(ctx, "room-1", "join", time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	// The joining device is a different machine with its own relay identity.
	joiner := &fakeRoomPeer{deviceID: "company-device", name: "company-pc", url: "wss://relay.test", offline: true}
	s.Remote.setPeer(joiner)
	if _, err := s.Remote.JoinConnection(ctx, created.Link); !errors.Is(err, mobilerelay.ErrPeerOffline) {
		t.Fatalf("offline join err = %v", err)
	}
	joiner.offline = false
	joiner.onSend = func(to, id, payload string) error {
		var req roomremote.JoinRequest
		if err := roomremote.DecodePeer([]byte(payload), &req); err != nil {
			return err
		}
		go s.Remote.resolveJoin(roomremote.JoinResult{
			V: roomremote.ProtocolVersion, Kind: roomremote.KindRoomJoinResult, RequestID: req.RequestID,
			OK: true, RoomThreadID: "room-1", RoomTitle: "Cloud Room",
			Members: []roomremote.JoinedMember{{DeviceID: joiner.deviceID, BotID: "dev-1", MemberKey: "host-device:dev-1", Slug: "developer", Name: "Company Dev"}},
		})
		return nil
	}
	res, err := s.Remote.JoinConnection(ctx, created.Link)
	if err != nil || !res.OK || res.RoomThreadID != "room-1" || len(res.Members) != 1 {
		t.Fatalf("join result = %+v, %v", res, err)
	}
}

func TestRoomRemoteTurnOfflineAndResultWait(t *testing.T) {
	ctx := context.Background()
	s, peer := newRemoteTestServer(t)
	// Offline no longer loses the order: it persists queued on the host
	// and the wait reports queued instead of a fake failure.
	peer.offline = true
	shortCtx, cancelShort := context.WithTimeout(ctx, 300*time.Millisecond)
	_, err := s.Remote.RunRemoteBotTurn(shortCtx, "company-device", bots.RemoteTurnRequest{
		RequestID: "req-offline", RoomID: "room-1", BotID: "dev-1", UserText: "later",
	})
	cancelShort()
	if err == nil || !strings.Contains(err.Error(), "queued") {
		t.Fatalf("offline turn err = %v, want queued", err)
	}
	rows, err := s.Remote.store.ListDispatch(ctx, "room-1")
	if err != nil || len(rows) != 1 || rows[0].State != roomremote.DispatchQueued {
		t.Fatalf("persisted queue = %+v err=%v", rows, err)
	}
	// Peer reconnects: dispatcher resends, result deletes the row.
	peer.offline = false
	s.Remote.wakeDispatcher()
	waitForCondition(t, 3*time.Second, func() bool {
		for _, f := range peer.sentFrames() {
			if strings.Contains(f.payload, "req-offline") {
				return true
			}
		}
		return false
	})
	s.Remote.onTurnResult(roomremote.TurnResult{
		V: roomremote.ProtocolVersion, Kind: roomremote.KindRoomTurnResult,
		RequestID: "req-offline", OK: true, Text: "done later",
	})
	if rows, _ := s.Remote.store.ListDispatch(ctx, "room-1"); len(rows) != 0 {
		t.Fatalf("queue after result = %+v, want empty", rows)
	}
	got := make(chan struct {
		res bots.RemoteTurnResult
		err error
	}, 1)
	go func() {
		res, err := s.Remote.RunRemoteBotTurn(ctx, "company-device", bots.RemoteTurnRequest{
			RequestID: "req-ok", RoomID: "room-1", RoomTitle: "Cloud Room", BotID: "dev-1", BotName: "Company Dev",
			EphemeralContext: "<bot_room>", UserText: "do it",
		})
		got <- struct {
			res bots.RemoteTurnResult
			err error
		}{res, err}
	}()
	waitForCondition(t, 2*time.Second, func() bool {
		for _, f := range peer.sentFrames() {
			if strings.Contains(f.payload, "req-ok") {
				return true
			}
		}
		return false
	})
	var req roomremote.TurnRequest
	for _, f := range peer.sentFrames() {
		if strings.Contains(f.payload, "req-ok") {
			if err := roomremote.DecodePeer([]byte(f.payload), &req); err != nil {
				t.Fatal(err)
			}
		}
	}
	if req.RequestID != "req-ok" || req.BotID != "dev-1" || req.UserText != "do it" || req.FromDeviceID != "host-device" {
		t.Fatalf("turn request = %+v", req)
	}
	s.Remote.resolveTurn(roomremote.TurnResult{
		V: roomremote.ProtocolVersion, Kind: roomremote.KindRoomTurnResult, RequestID: "req-ok",
		OK: true, Text: "remote answer", CostUsd: 0.03,
	})
	select {
	case out := <-got:
		if out.err != nil || out.res.Text != "remote answer" || out.res.CostUsd != 0.03 {
			t.Fatalf("turn result = %+v, %v", out.res, out.err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("RunRemoteBotTurn did not finish")
	}
}

func TestRoomRemotePresenceAndIdentity(t *testing.T) {
	ctx := context.Background()
	s, peer := newRemoteTestServer(t)
	peer.agents = []mobilerelay.PresenceAgent{{ID: "company-device", Name: "Company", Device: "company-pc", Online: true}}
	agents, err := s.Remote.refreshPresence(ctx)
	if err != nil || len(agents) != 1 || !agents[0].Online {
		t.Fatalf("presence = %+v, %v", agents, err)
	}
	if on, name, known := s.Remote.online("company-device"); !known || !on || name != "company-pc" {
		t.Fatalf("cached online = %v/%q/%v", on, name, known)
	}
	id := s.Remote.identity()
	if id["deviceId"] != "host-device" || id["deviceName"] != "cloud-pc" || id["relayUrl"] != "wss://relay.test" {
		t.Fatalf("identity = %+v", id)
	}
}

func waitForCondition(t *testing.T, timeout time.Duration, fn func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if fn() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("condition not met in time")
}
