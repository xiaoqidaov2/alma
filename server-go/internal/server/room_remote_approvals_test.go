package server

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/yetone/alma/server-go/internal/bots"
	"github.com/yetone/alma/server-go/internal/jsonx"
	"github.com/yetone/alma/server-go/internal/mobilerelay"
	"github.com/yetone/alma/server-go/internal/roomremote"
	"github.com/yetone/alma/server-go/internal/toolapproval"
)

func approvalInput(threadID, command string) toolapproval.Input {
	o := jsonx.NewObject()
	o.Set("source", "bash")
	o.Set("title", "Run command?")
	o.Set("message", command)
	o.Set("threadId", threadID)
	meta := jsonx.NewObject()
	meta.Set("command", command)
	o.Set("metadata", meta)
	return toolapproval.InputFrom(o)
}

// The member computer forwards a remote lane's card to the room host, and
// the host owner's answer settles the local card — even with no local
// window listening (the forwarder counts as someone who can answer).
func TestRoomRemoteApprovalForwardAndHostAnswer(t *testing.T) {
	t.Setenv("ALMA_TOOL_APPROVAL", "ask")
	s, peer := newRemoteTestServer(t)
	s.Approvals = &toolapproval.Dispatcher{
		ShownThread: func(string) string { return "remote:room-1" },
	}
	s.Remote.watchApprovals()
	end := s.Remote.beginActiveTurn("room-1", activeTurnRoute{
		hostDeviceID: "host-device", botID: "dev-1", botName: "Company Dev",
	})
	defer end()

	dec := make(chan toolapproval.Decision, 1)
	go func() {
		dec <- s.Approvals.Request(context.Background(), approvalInput("lane-1", "ls ~/Documents"))
	}()

	waitForCondition(t, 2*time.Second, func() bool { return len(peer.sentFrames()) >= 1 })
	frame := peer.sentFrames()[0]
	if frame.to != "host-device" {
		t.Fatalf("forwarded to %q, want host-device", frame.to)
	}
	var fwd roomremote.ApprovalRequest
	if err := roomremote.DecodePeer([]byte(frame.payload), &fwd); err != nil {
		t.Fatal(err)
	}
	if fwd.Kind != roomremote.KindRoomApprovalRequest || fwd.RoomID != "room-1" || fwd.BotName != "Company Dev" ||
		!strings.Contains(string(fwd.Request), "ls ~/Documents") {
		t.Fatalf("forwarded approval = %+v %s", fwd, fwd.Request)
	}
	// Still pending locally: no no-window denial.
	select {
	case d := <-dec:
		t.Fatalf("card settled before the host answered: %+v", d)
	case <-time.After(100 * time.Millisecond):
	}

	// A stranger peer cannot approve it.
	raw, _ := roomremote.EncodePeer(roomremote.ApprovalResult{
		V: roomremote.ProtocolVersion, Kind: roomremote.KindRoomApprovalResult,
		RequestID: fwd.RequestID, RoomID: "room-1", Approved: true, Action: "allow_once",
	})
	s.Remote.handlePeer(mobilerelay.PeerFrame{From: "stranger-device", S: string(raw)})
	select {
	case d := <-dec:
		t.Fatalf("stranger settled the card: %+v", d)
	case <-time.After(100 * time.Millisecond):
	}

	// The host owner's answer settles it.
	s.Remote.handlePeer(mobilerelay.PeerFrame{From: "host-device", S: string(raw)})
	select {
	case d := <-dec:
		if !d.Approved || d.Action != "allow_once" {
			t.Fatalf("decision = %+v", d)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("host answer did not settle the local card")
	}
	// The local resolution is forwarded back to dismiss the host copy.
	waitForCondition(t, 2*time.Second, func() bool { return len(peer.sentFrames()) >= 2 })
	var back roomremote.ApprovalResult
	if err := roomremote.DecodePeer([]byte(peer.sentFrames()[1].payload), &back); err != nil {
		t.Fatal(err)
	}
	if back.RequestID != fwd.RequestID || !back.Approved {
		t.Fatalf("resolution forwarded back = %+v", back)
	}
}

// The host raises a forwarded card under the room (bypassing its own
// headless auto policy), and the owner's answer goes back to the member.
func TestRoomRemoteApprovalInjectInRoom(t *testing.T) {
	t.Setenv("ALMA_TOOL_APPROVAL", "auto") // the cloud host's own policy
	ctx := context.Background()
	s, peer := newRemoteTestServer(t)
	s.Approvals = &toolapproval.Dispatcher{DB: s.DB}
	if _, err := s.Bots.AddRemoteMembers(ctx, "room-1", []bots.RemoteMemberInput{
		{DeviceID: "company-device", DeviceName: "DESKTOP-TEST", BotID: "dev-1", Slug: "developer", Name: "Company Dev"},
	}); err != nil {
		t.Fatal(err)
	}

	card := jsonx.NewObject()
	card.Set("requestId", "tool-approval-test-1")
	card.Set("source", "bash")
	card.Set("title", "Run command?")
	card.Set("message", "ls ~/Documents")
	card.Set("threadId", "remote:room-1")
	meta := jsonx.NewObject()
	meta.Set("command", "ls ~/Documents")
	card.Set("metadata", meta)
	raw, err := roomremote.EncodePeer(roomremote.ApprovalRequest{
		V: roomremote.ProtocolVersion, Kind: roomremote.KindRoomApprovalRequest,
		RequestID: "tool-approval-test-1", RoomID: "room-1", BotName: "Company Dev",
		Request: json.RawMessage(jsonx.Marshal(card)),
	})
	if err != nil {
		t.Fatal(err)
	}

	// A non-member device cannot inject a card into the room.
	s.Remote.handlePeer(mobilerelay.PeerFrame{From: "stranger-device", Device: "stranger", S: string(raw)})
	time.Sleep(100 * time.Millisecond)
	if n := len(s.Approvals.Pending()); n != 0 {
		t.Fatalf("stranger injected %d cards", n)
	}

	// In production handlePeerFrame runs this on its own goroutine; the
	// injected card blocks until answered.
	go s.Remote.handlePeer(mobilerelay.PeerFrame{From: "company-device", Device: "DESKTOP-TEST", S: string(raw)})
	waitForCondition(t, 2*time.Second, func() bool { return len(s.Approvals.Pending()) == 1 })
	pending, ok := jsonx.AsObject(s.Approvals.Pending()[0])
	if !ok {
		t.Fatal("pending card is not an object")
	}
	if pending.Val("threadId") != "room-1" {
		t.Fatalf("card threadId = %v, want the room", pending.Val("threadId"))
	}
	if title, _ := pending.Val("title").(string); !strings.Contains(title, "Company Dev") || !strings.Contains(title, "DESKTOP-TEST") {
		t.Fatalf("card title = %q, want member and device label", title)
	}
	pmeta, _ := jsonx.AsObject(pending.Val("metadata"))
	if desc, _ := pmeta.Val("description").(string); !strings.Contains(desc, "DESKTOP-TEST") || !strings.Contains(desc, "远程设备") {
		t.Fatalf("card description = %q, want device label", desc)
	}
	// Auto policy must not have answered it: it is still pending above.

	resp := jsonx.NewObject()
	resp.Set("action", "allow_once")
	if !s.Approvals.Respond("tool-approval-test-1", resp) {
		t.Fatal("owner answer did not settle the injected card")
	}
	waitForCondition(t, 2*time.Second, func() bool { return len(peer.sentFrames()) >= 1 })
	frame := peer.sentFrames()[len(peer.sentFrames())-1]
	if frame.to != "company-device" {
		t.Fatalf("answer sent to %q, want company-device", frame.to)
	}
	var res roomremote.ApprovalResult
	if err := roomremote.DecodePeer([]byte(frame.payload), &res); err != nil {
		t.Fatal(err)
	}
	if res.RequestID != "tool-approval-test-1" || !res.Approved || res.Action != "allow_once" {
		t.Fatalf("answer = %+v", res)
	}
}
