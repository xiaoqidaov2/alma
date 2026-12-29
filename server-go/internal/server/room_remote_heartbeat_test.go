package server

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/yetone/alma/server-go/internal/mobilerelay"
	"github.com/yetone/alma/server-go/internal/roomremote"
)

func pongFrame(seq uint64) mobilerelay.PeerFrame {
	raw, _ := roomremote.EncodePeer(roomremote.Pong{
		V: 1, Kind: roomremote.KindRoomPong, Seq: seq, MonoMs: 1234,
		Caps: []string{roomremote.CapHeartbeat, roomremote.CapTurnAck},
	})
	return mobilerelay.PeerFrame{From: "company-device", Device: "company-pc", S: string(raw)}
}

func TestHeartbeatSuspectAndProbe(t *testing.T) {
	s, peer := newRemoteTestServer(t)
	s.Remote.presence["company-device"] = presenceEntry{online: true, deviceName: "company-pc"}
	// No pong yet: relay presence rules.
	if got := s.Remote.presenceState("company-device"); got != "online" {
		t.Fatalf("state=%s want online", got)
	}
	s.Remote.handlePong(pongFrame(5), []byte(pongFrame(5).S))
	if got := s.Remote.presenceState("company-device"); got != "online" {
		t.Fatalf("after pong state=%s", got)
	}
	// Stale seq replay does not refresh.
	s.Remote.heartbeatMu.Lock()
	s.Remote.heartbeats["company-device"].lastPongAt = time.Now().Add(-2 * time.Minute)
	s.Remote.heartbeatMu.Unlock()
	s.Remote.handlePong(pongFrame(3), []byte(pongFrame(3).S))
	if got := s.Remote.presenceState("company-device"); got != "suspect" {
		t.Fatalf("stale pong state=%s want suspect", got)
	}
	// Probe: capable peer that never pongs -> suspect error, order queued.
	oldWait := heartbeatProbeWait
	heartbeatProbeWait = 200 * time.Millisecond
	defer func() { heartbeatProbeWait = oldWait }()
	if err := s.Remote.probePeer(context.Background(), "company-device"); err == nil ||
		!strings.Contains(err.Error(), "suspect") {
		t.Fatalf("probe err=%v want suspect", err)
	}
	// Legacy peer (never ponged): probe passes so old builds still dispatch.
	if err := s.Remote.probePeer(context.Background(), "legacy-device"); err != nil {
		t.Fatalf("legacy probe err=%v want nil", err)
	}
	_ = peer
}

func TestHeartbeatPingPongRoundTrip(t *testing.T) {
	s, peer := newRemoteTestServer(t)
	raw, _ := roomremote.EncodePeer(roomremote.Ping{V: 1, Kind: roomremote.KindRoomPing, Seq: 7, MonoMs: 99})
	s.Remote.handlePing(mobilerelay.PeerFrame{From: "company-device"}, raw)
	frames := peer.sentFrames()
	if len(frames) != 1 {
		t.Fatalf("frames=%d", len(frames))
	}
	var pong roomremote.Pong
	if err := roomremote.DecodePeer([]byte(frames[0].payload), &pong); err != nil {
		t.Fatal(err)
	}
	if pong.Seq != 7 || len(pong.Caps) == 0 {
		t.Fatalf("pong=%+v", pong)
	}
}
