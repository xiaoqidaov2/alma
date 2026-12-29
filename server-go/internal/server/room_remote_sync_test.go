package server

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/yetone/alma/server-go/internal/bots"
	"github.com/yetone/alma/server-go/internal/roomremote"
)

// A host snapshot mirrors into local rows so the member device lists and
// opens the room like its own.
func TestApplyRoomSyncMirrorsRoom(t *testing.T) {
	s, _ := newRemoteTestServer(t)
	sync := &roomremote.RoomSync{
		V: roomremote.ProtocolVersion, Kind: roomremote.KindRoomSync,
		RoomID: "host-room-1", Title: "小卡皮指挥部",
		HostDeviceID: "host-device", HostName: "htch-runtime",
		Members: []roomremote.SyncMember{
			{BotID: "alma", Slug: "alma", Name: "云端助手", Enabled: true, DeviceName: "htch-runtime"},
			{BotID: "alma", Slug: "company-alma", Name: "公司助手", Enabled: true, Remote: true, DeviceName: "DESKTOP-BGE6NP7"},
		},
		Participants: []roomremote.SyncParticipant{
			{Kind: "owner", Name: "Owner (User)", Online: true},
			{Kind: "router", Name: "Router (小卡皮)", Online: true},
		},
		ActivePath: []string{"host-room-1--m1"},
		Messages: []roomremote.SyncMessage{
			{ID: "host-room-1--m1", Message: `{"id":"m1","role":"assistant","parts":[{"type":"text","text":"hi"}]}`, Metadata: "{}", Timestamp: "2026-12-29T00:00:00Z"},
		},
	}
	changed, err := s.Remote.applyRoomSync(context.Background(), sync)
	if err != nil {
		t.Fatal(err)
	}
	if !changed {
		t.Fatal("first mirror apply must report the room list changed (desktop reloads Rooms on it)")
	}
	rooms, err := s.Bots.ListRooms(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	var found bool
	for _, r := range rooms {
		if r.ThreadID == "host-room-1" {
			found = true
			if !r.JoinedRemote || r.HostName != "htch-runtime" {
				t.Fatalf("mirror flags = %+v", r)
			}
			if len(r.Members) != 2 || len(r.Participants) != 2 {
				t.Fatalf("roster = %d members %d participants", len(r.Members), len(r.Participants))
			}
		}
	}
	if !found {
		t.Fatalf("mirrored room not listed: %+v", rooms)
	}
	var n int
	if err := s.DB().QueryRow(`SELECT COUNT(*) FROM chat_messages WHERE thread_id = 'host-room-1'`).Scan(&n); err != nil || n != 1 {
		t.Fatalf("mirrored messages = %d, %v", n, err)
	}
	// Re-applying the same snapshot does not duplicate and does not
	// report a change: the host re-pushes every minute.
	changed, err = s.Remote.applyRoomSync(context.Background(), sync)
	if err != nil {
		t.Fatal(err)
	}
	if changed {
		t.Fatal("unchanged snapshot must not report a room-list change")
	}
	// A rename on the host is a change again.
	sync.Title = "小卡皮指挥部·改名"
	changed, err = s.Remote.applyRoomSync(context.Background(), sync)
	if err != nil {
		t.Fatal(err)
	}
	if !changed {
		t.Fatal("renamed mirror must report the room list changed")
	}
	if err := s.DB().QueryRow(`SELECT COUNT(*) FROM chat_messages WHERE thread_id = 'host-room-1'`).Scan(&n); err != nil || n != 1 {
		t.Fatalf("after re-sync messages = %d, %v", n, err)
	}
}

// A bot reply posted on the host must push a mirror sync immediately, not
// wait for the 60s periodic push: the desktop mirror otherwise reads as
// "nobody replied" while the phone (paired to the host) already sees it.
func TestPostRoomMessagePushesMirrorSync(t *testing.T) {
	s, peer := newRemoteTestServer(t)
	ctx := context.Background()
	if _, err := s.Bots.AddRemoteMember(ctx, "room-1", bots.RemoteMemberInput{DeviceID: "company-device", DeviceName: "company-pc", BotID: "dev-1", Slug: "developer", Name: "Company Dev"}); err != nil {
		t.Fatal(err)
	}
	h := &serverBotHost{s: s}
	if id := h.PostRoomMessage(ctx, "room-1", "在呢", nil, nil, "bot-room"); id == "" {
		t.Fatal("post failed")
	}
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		for _, f := range peer.sentFrames() {
			if f.to == "company-device" && strings.Contains(f.payload, "在呢") {
				return
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("no mirror sync with the reply pushed; frames=%+v", peer.sentFrames())
}
