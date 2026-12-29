package server

import (
	"context"
	"strings"
	"testing"

	"github.com/yetone/alma/server-go/internal/bots"
	"github.com/yetone/alma/server-go/internal/mobilerelay"
	"github.com/yetone/alma/server-go/internal/roomremote"
)

// T-421: this machine's model list is its own, exact provider:model
// only; another machine's pick never validates here.
func TestLocalModelEntriesDeviceIsolated(t *testing.T) {
	s, _ := newRemoteTestServer(t)
	ctx := context.Background()
	if _, err := s.db.ExecContext(ctx, `
		INSERT INTO providers (id, name, type, api_key, models, available_models, enabled, created_at, updated_at)
		VALUES ('cctq', 'cctq', 'custom', 'k', '["gpt-6.2-sol"]', '[{"id":"gpt-6.2-sol","name":"GPT-6.2 Sol"}]', 1, '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z'),
		       ('ark', 'Volcengine Ark', 'custom', 'k', '["deepseek-v4.1-flash"]', '[]', 1, '2026-01-02T00:00:00Z', '2026-01-02T00:00:00Z'),
		       ('off', 'Off', 'custom', 'k', '["nope"]', '[]', 0, '2026-01-03T00:00:00Z', '2026-01-03T00:00:00Z')`); err != nil {
		t.Fatal(err)
	}
	entries := s.localModelEntries(ctx)
	keys := map[string]roomremote.ModelEntry{}
	for _, e := range entries {
		keys[e.Key] = e
	}
	if e, ok := keys["cctq:gpt-6.2-sol"]; !ok || e.Name != "GPT-6.2 Sol" || e.ProviderName != "cctq" {
		t.Fatalf("entries = %+v", entries)
	}
	if _, ok := keys["off:nope"]; ok {
		t.Fatalf("disabled provider listed: %+v", entries)
	}
	if !s.localModelAvailable(ctx, "cctq:gpt-6.2-sol") {
		t.Fatal("own model should validate")
	}
	for _, foreign := range []string{"gpt-6.2-sol", "magpie:gpt-6.2-sol", "cctq:deepseek-v4.1-flash", ""} {
		if s.localModelAvailable(ctx, foreign) {
			t.Fatalf("foreign/bare model %q validated on this device", foreign)
		}
	}
}

// T-421: fetching a remote bot's models asks ITS machine and returns
// its list verbatim.
func TestFetchRemoteModelsAsksThatDevice(t *testing.T) {
	s, peer := newRemoteTestServer(t)
	peer.onSend = func(to, id, payload string) error {
		var req roomremote.ModelsRequest
		if err := roomremote.DecodePeer([]byte(payload), &req); err != nil {
			return err
		}
		if req.Kind != roomremote.KindRoomModels || to != "device-company" {
			t.Errorf("models request to=%s kind=%s", to, req.Kind)
		}
		go s.Remote.resolveModels(roomremote.ModelsResult{
			V: roomremote.ProtocolVersion, Kind: roomremote.KindRoomModelsResult,
			RequestID: req.RequestID, OK: true,
			Models: []roomremote.ModelEntry{{Key: "cctq:gpt-6.2-sol", Name: "GPT-6.2 Sol", ProviderName: "cctq"}},
		})
		return nil
	}
	models, err := s.Remote.fetchRemoteModels(context.Background(), "device-company", "dev-1")
	if err != nil {
		t.Fatal(err)
	}
	if len(models) != 1 || models[0].Key != "cctq:gpt-6.2-sol" {
		t.Fatalf("models = %+v", models)
	}
	peer.offline = true
	if _, err := s.Remote.fetchRemoteModels(context.Background(), "device-company", "dev-1"); err == nil ||
		!strings.Contains(err.Error(), mobilerelay.ErrPeerOffline.Error()) {
		t.Fatalf("offline fetch err = %v", err)
	}
}

// T-421: a dispatched turn naming a model this machine does not have
// fails explicitly instead of silently running the old model.
func TestExecuteLocalTurnUnknownModelErrors(t *testing.T) {
	s, _ := newRemoteTestServer(t)
	ctx := context.Background()
	bot, err := s.Bots.Registry.EnsureDefaultBot(ctx, "th_main")
	if err != nil {
		t.Fatal(err)
	}
	_, err = s.Remote.executeLocalTurn(ctx, roomremote.TurnRequest{
		RequestID: "r1", RoomID: "room-1", BotID: bot.ID, Model: "cctq:gpt-6.2-sol", UserText: "hi",
	})
	if err == nil || !strings.Contains(err.Error(), "not available on this device") {
		t.Fatalf("executeLocalTurn err = %v", err)
	}
}

// T-422: Remote is host-relative. On a member device its own bot is
// "remote" in the host roster; asking for its models must answer from
// this machine, never peer-to-self (the self peer 502).
func TestFetchModelsSelfDeviceLocalList(t *testing.T) {
	s, peer := newRemoteTestServer(t)
	ctx := context.Background()
	if _, err := s.db.ExecContext(ctx, `
		INSERT INTO providers (id, name, type, api_key, models, available_models, enabled, created_at, updated_at)
		VALUES ('cctq', 'cctq', 'custom', 'k', '["gpt-6.2-sol"]', '[]', 1, '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z')`); err != nil {
		t.Fatal(err)
	}
	peer.onSend = func(to, id, payload string) error {
		t.Errorf("self models went over peer to %s", to)
		return nil
	}
	models, err := s.Remote.fetchRemoteModels(ctx, "host-device", "alma")
	if err != nil {
		t.Fatal(err)
	}
	if len(models) != 1 || models[0].Key != "cctq:gpt-6.2-sol" {
		t.Fatalf("self models = %+v", models)
	}
}

// T-422: the same botId "alma" on the host and on a member device are
// two members. A pick for one never lands on the other, and the roster
// view carries device+bot identity and each member's own model.
func TestSameBotIDTwoDevicesModelIsolation(t *testing.T) {
	s, _ := newRemoteTestServer(t)
	ctx := context.Background()
	if _, err := s.db.ExecContext(ctx, `
		INSERT INTO providers (id, name, type, api_key, models, available_models, enabled, created_at, updated_at)
		VALUES ('magpie', 'Magpie', 'custom', 'k', '["auto/deepseek-v4.1-flash"]', '[]', 1, '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z')`); err != nil {
		t.Fatal(err)
	}
	bot, err := s.Bots.Registry.EnsureDefaultBot(ctx, "th_main")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.db.ExecContext(ctx, `INSERT INTO bot_room_members (room_thread_id, bot_id, role, joined_at) VALUES ('room-1', ?, 'member', '2026-01-01T00:00:00Z')`, bot.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Bots.AddRemoteMember(ctx, "room-1", bots.RemoteMemberInput{DeviceID: "device-company", DeviceName: "DESKTOP-BGE6NP7", BotID: "alma", Slug: "alma", Name: "Company Helper"}); err != nil {
		t.Fatal(err)
	}
	// Pick for the company alma: roster only, host profile untouched.
	if _, err := s.Remote.setMemberModel(ctx, "room-1", "device-company", "alma", "cctq:gpt-6.2-sol"); err != nil {
		t.Fatal(err)
	}
	// Pick for the host alma: profile only, roster untouched.
	if _, err := s.Remote.setMemberModel(ctx, "room-1", "host-device", "alma", "magpie:auto/deepseek-v4.1-flash"); err != nil {
		t.Fatal(err)
	}
	room, err := s.Bots.GetRoom(ctx, "room-1")
	if err != nil || room == nil {
		t.Fatalf("room %v %v", room, err)
	}
	byKey := map[string]string{}
	for _, m := range room.Members {
		byKey[m.MemberKey] = m.Model
		if m.DeviceID == "" || m.MemberKey != m.DeviceID+":"+m.BotID {
			t.Fatalf("member identity not device+bot: %+v", m)
		}
	}
	if byKey["device-company:alma"] != "cctq:gpt-6.2-sol" {
		t.Fatalf("company alma model = %q (%v)", byKey["device-company:alma"], byKey)
	}
	if byKey["host-device:alma"] != "magpie:auto/deepseek-v4.1-flash" {
		t.Fatalf("host alma model = %q (%v)", byKey["host-device:alma"], byKey)
	}
	// A foreign model for the host alma is refused, not stored.
	if _, err := s.Remote.setMemberModel(ctx, "room-1", "host-device", "alma", "cctq:gpt-6.2-sol"); err == nil {
		t.Fatal("foreign model accepted for host alma")
	}
}

// T-422: on a member device (mirrored room), picking a model forwards
// to the host roster and the mirrored chip reflects it immediately.
func TestJoinedRoomModelPickForwardsToHost(t *testing.T) {
	s, peer := newRemoteTestServer(t)
	ctx := context.Background()
	if err := roomremote.EnsureTables(ctx, s.db); err != nil {
		t.Fatal(err)
	}
	members := `[{"botId":"alma","slug":"alma","name":"Cloud Helper","color":"#000","description":"","role":"member","enabled":true,"joinedAt":"","memberKey":"host-device:alma","deviceId":"host-device","deviceName":"htch-runtime"},` +
		`{"botId":"alma","slug":"alma","name":"Company Helper","color":"#111","description":"","role":"member","enabled":true,"joinedAt":"","memberKey":"host-device2:alma","deviceId":"host-device2","deviceName":"DESKTOP-BGE6NP7","remote":true}]`
	// This device is host-device2's mirror: rename self accordingly.
	peer.deviceID = "host-device2"
	if _, err := s.db.ExecContext(ctx, `INSERT INTO bot_room_joined (thread_id, host_device_id, host_name, members_json, participants_json, updated_at) VALUES ('room-1','host-device','htch-runtime',?,'[]','2026-01-01T00:00:00Z')`, members); err != nil {
		t.Fatal(err)
	}
	peer.onSend = func(to, id, payload string) error {
		var req roomremote.ModelSetRequest
		if err := roomremote.DecodePeer([]byte(payload), &req); err != nil {
			return err
		}
		if to != "host-device" || req.Kind != roomremote.KindRoomModelSet || req.DeviceID != "host-device2" || req.BotID != "alma" || req.Model != "cctq:gpt-6.2-sol" {
			t.Errorf("forward to=%s req=%+v", to, req)
		}
		go s.Remote.resolveModelSet(roomremote.ModelSetResult{
			V: roomremote.ProtocolVersion, Kind: roomremote.KindRoomModelSetResult,
			RequestID: req.RequestID, OK: true,
		})
		return nil
	}
	room, err := s.Remote.setMemberModel(ctx, "room-1", "host-device2", "alma", "cctq:gpt-6.2-sol")
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, m := range room.Members {
		if m.DeviceID == "host-device2" && m.Model == "cctq:gpt-6.2-sol" {
			found = true
		}
		if m.DeviceID == "host-device" && m.Model != "" {
			t.Fatalf("cloud alma model polluted: %+v", m)
		}
	}
	if !found {
		t.Fatalf("mirrored pick not reflected: %+v", room.Members)
	}
}
