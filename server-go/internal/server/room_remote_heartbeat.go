package server

import (
	"context"
	"errors"
	"sync/atomic"
	"time"

	"github.com/yetone/alma/server-go/internal/mobilerelay"
	"github.com/yetone/alma/server-go/internal/roomremote"
)

// Heartbeat anti-fake-online (stage 3.4).
//
// Relay presence can say "online" while the peer no longer answers
// (half-open socket, hung process): dispatch then times out and reads as
// a model failure. Each device pings its known peers with a strictly
// increasing sequence and its monotonic clock; the peer pongs with its
// own monotonic clock and capabilities. A peer that proved it speaks
// heartbeat but stops ponging degrades to 疑似离线 (suspect), and dispatch
// probes before leasing an order to it. Peers that never ponged (older
// builds) keep the legacy presence behavior — probing must not break
// dispatch to a not-yet-upgraded company machine.

var (
	heartbeatInterval  = 30 * time.Second
	heartbeatSuspect   = 90 * time.Second
	heartbeatProbeWait = 3 * time.Second
	processStart       = time.Now()
)

func monoMs() int64 { return time.Since(processStart).Milliseconds() }

type heartbeatEntry struct {
	lastSeq    uint64 // highest pong seq accepted (monotonic per peer)
	lastPongAt time.Time
	caps       map[string]bool
	probed     bool // we have pinged at least once
}

func (svc *roomRemoteService) heartbeatState(deviceID string) (heartbeatEntry, bool) {
	svc.heartbeatMu.Lock()
	defer svc.heartbeatMu.Unlock()
	e, ok := svc.heartbeats[deviceID]
	if !ok {
		return heartbeatEntry{}, false
	}
	return *e, true
}

func (svc *roomRemoteService) peerCap(deviceID, capName string) bool {
	e, ok := svc.heartbeatState(deviceID)
	return ok && e.caps[capName]
}

// presenceState is the UI label source: online | suspect | offline |
// unknown. Suspect = relay says online but heartbeat went quiet.
func (svc *roomRemoteService) presenceState(deviceID string) string {
	on, _, known := svc.online(deviceID)
	e, hasBeat := svc.heartbeatState(deviceID)
	if hasBeat && e.caps[roomremote.CapHeartbeat] && !e.lastPongAt.IsZero() &&
		time.Since(e.lastPongAt) > heartbeatSuspect {
		if known && !on {
			return "offline"
		}
		return "suspect"
	}
	if !known {
		return "unknown"
	}
	if on {
		return "online"
	}
	return "offline"
}

// notePeerFrame: any frame from a peer proves liveness right now.
func (svc *roomRemoteService) notePeerFrame(deviceID string) {
	svc.heartbeatMu.Lock()
	defer svc.heartbeatMu.Unlock()
	if svc.heartbeats == nil {
		svc.heartbeats = map[string]*heartbeatEntry{}
	}
	e := svc.heartbeats[deviceID]
	if e == nil {
		e = &heartbeatEntry{}
		svc.heartbeats[deviceID] = e
	}
	// Only refresh the pong clock for peers already proven capable;
	// otherwise a legacy peer's frames would mask missing heartbeat.
	if e.caps[roomremote.CapHeartbeat] {
		e.lastPongAt = time.Now()
	}
}

func (svc *roomRemoteService) sendPing(ctx context.Context, deviceID string) (uint64, error) {
	seq := atomic.AddUint64(&svc.pingSeq, 1)
	svc.heartbeatMu.Lock()
	if svc.heartbeats == nil {
		svc.heartbeats = map[string]*heartbeatEntry{}
	}
	e := svc.heartbeats[deviceID]
	if e == nil {
		e = &heartbeatEntry{}
		svc.heartbeats[deviceID] = e
	}
	e.probed = true
	svc.heartbeatMu.Unlock()
	err := svc.sendPeerPayload(ctx, deviceID, "ping", roomremote.Ping{
		V: roomremote.ProtocolVersion, Kind: roomremote.KindRoomPing,
		Seq: seq, MonoMs: monoMs(),
	})
	return seq, err
}

func (svc *roomRemoteService) handlePing(pf mobilerelay.PeerFrame, raw []byte) {
	var ping roomremote.Ping
	if roomremote.DecodePeer(raw, &ping) != nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_ = svc.sendPeerPayload(ctx, pf.From, "pong", roomremote.Pong{
		V: roomremote.ProtocolVersion, Kind: roomremote.KindRoomPong,
		Seq: ping.Seq, MonoMs: monoMs(),
		Caps: []string{
			roomremote.CapTurnAck, roomremote.CapHeartbeat,
			roomremote.CapAttachmentHash, roomremote.CapAudit,
		},
	})
}

func (svc *roomRemoteService) handlePong(pf mobilerelay.PeerFrame, raw []byte) {
	var pong roomremote.Pong
	if roomremote.DecodePeer(raw, &pong) != nil {
		return
	}
	svc.heartbeatMu.Lock()
	if svc.heartbeats == nil {
		svc.heartbeats = map[string]*heartbeatEntry{}
	}
	e := svc.heartbeats[pf.From]
	if e == nil {
		e = &heartbeatEntry{}
		svc.heartbeats[pf.From] = e
	}
	// Sequence must move forward; a replayed/stale pong proves nothing.
	if pong.Seq < e.lastSeq {
		svc.heartbeatMu.Unlock()
		return
	}
	e.lastSeq = pong.Seq
	e.lastPongAt = time.Now()
	e.caps = map[string]bool{}
	for _, c := range pong.Caps {
		e.caps[c] = true
	}
	wait := svc.pongWait[pf.From]
	delete(svc.pongWait, pf.From)
	svc.heartbeatMu.Unlock()
	if wait != nil {
		select {
		case wait <- pong:
		default:
		}
	}
}

// probePeer runs before dispatch. Fresh pong (<30s) passes instantly.
// A capable peer that does not pong within the wait is suspect and the
// order stays queued. A peer that never proved heartbeat capability
// (older build) passes on legacy presence so dispatch keeps working
// until it upgrades.
func (svc *roomRemoteService) probePeer(ctx context.Context, deviceID string) error {
	if e, ok := svc.heartbeatState(deviceID); ok && e.caps[roomremote.CapHeartbeat] &&
		time.Since(e.lastPongAt) < heartbeatInterval {
		return nil
	}
	wait := make(chan roomremote.Pong, 1)
	svc.heartbeatMu.Lock()
	if svc.pongWait == nil {
		svc.pongWait = map[string]chan roomremote.Pong{}
	}
	svc.pongWait[deviceID] = wait
	svc.heartbeatMu.Unlock()
	defer func() {
		svc.heartbeatMu.Lock()
		delete(svc.pongWait, deviceID)
		svc.heartbeatMu.Unlock()
	}()
	waitFor := heartbeatProbeWait
	if !svc.peerCap(deviceID, roomremote.CapHeartbeat) && waitFor > 800*time.Millisecond {
		waitFor = 800 * time.Millisecond // first contact / legacy peer
	}
	pctx, cancel := context.WithTimeout(ctx, waitFor)
	defer cancel()
	if _, err := svc.sendPing(pctx, deviceID); err != nil {
		return err
	}
	select {
	case <-wait:
		return nil
	case <-pctx.Done():
		if svc.peerCap(deviceID, roomremote.CapHeartbeat) {
			return errors.New("suspect offline: heartbeat probe timed out, order stays queued")
		}
		return nil // legacy peer: no heartbeat to judge by
	}
}

// heartbeatLoop pings every peer presence knows about, so suspect
// degradation happens even without dispatch traffic.
func (svc *roomRemoteService) heartbeatLoop() {
	ticker := time.NewTicker(heartbeatInterval)
	defer ticker.Stop()
	for range ticker.C {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		agents, err := svc.refreshPresence(ctx)
		if err == nil {
			self := ""
			if p := svc.peer(); p != nil {
				self = p.DeviceID()
			}
			for _, a := range agents {
				if a.ID == self || !a.Online {
					continue
				}
				pctx, pcancel := context.WithTimeout(ctx, 5*time.Second)
				_, _ = svc.sendPing(pctx, a.ID)
				pcancel()
			}
		}
		cancel()
	}
}
