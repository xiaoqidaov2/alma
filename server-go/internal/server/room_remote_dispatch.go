package server

import (
	"context"
	"errors"
	"log"
	"time"

	"github.com/yetone/alma/server-go/internal/bots"
	"github.com/yetone/alma/server-go/internal/mobilerelay"
	"github.com/yetone/alma/server-go/internal/roomremote"
)

// Host persistent dispatch (stage 3.1): every remote room turn is
// persisted before sending, re-sent when the peer reconnects, and deleted
// only when its result returns. A host restart loses nothing: the
// dispatcher picks queued rows back up, and a result whose original lane
// is gone is posted into the room under the member's identity.

var dispatchLeaseTTL = 12 * time.Minute

func (svc *roomRemoteService) wakeDispatcher() {
	select {
	case svc.dispatchWake <- struct{}{}:
	default:
	}
}

func (svc *roomRemoteService) dispatchLoop() {
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	for {
		svc.dispatchOnce()
		select {
		case <-ticker.C:
		case <-svc.dispatchWake:
		}
	}
}

func (svc *roomRemoteService) dispatchOnce() {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	if _, err := svc.db(ctx); err != nil {
		return
	}
	if _, err := svc.store.ExpireDispatchLeases(ctx); err != nil {
		log.Printf("[room-remote] expire dispatch leases: %v", err)
	}
	rows, err := svc.store.ListDispatch(ctx, "")
	if err != nil {
		return
	}
	for _, row := range rows {
		if row.State != roomremote.DispatchQueued {
			continue
		}
		svc.tryDispatch(ctx, row)
	}
}

// tryDispatch claims the lease for one queued row and sends it. Any
// failure returns the row to queued with the reason recorded — never a
// silent drop, never a silent re-route to another machine.
func (svc *roomRemoteService) tryDispatch(ctx context.Context, row roomremote.DispatchRow) {
	claimed, err := svc.store.ClaimDispatch(ctx, row.RequestID, dispatchLeaseTTL)
	if err != nil || !claimed {
		return // another order for this bot holds the lease
	}
	release := func(cause error) {
		_ = svc.store.ReleaseDispatch(context.Background(), row.RequestID, cause.Error())
		svc.audit(row.RoomID, row.DeviceID, row.BotID, row.Request.Author, row.Request.Model,
			"dispatch.queued", "send failed, will resend: "+cause.Error())
	}
	// Heartbeat probe before dispatch (stage 3.4): a peer that proved it
	// speaks heartbeat but stops ponging is 疑似离线 — keep the order
	// queued instead of leasing it into the void.
	if err := svc.probePeer(ctx, row.DeviceID); err != nil {
		release(err)
		return
	}
	// Attachment hash pull (stage 3.2): only missing bytes travel.
	wire := row.Request
	if err := svc.syncAttachments(ctx, row.DeviceID, &wire); err != nil {
		release(err)
		return
	}
	if err := svc.sendPeerPayload(ctx, row.DeviceID, "turn", wire); err != nil {
		release(err)
		return
	}
	svc.audit(row.RoomID, row.DeviceID, row.BotID, row.Request.Author, row.Request.Model,
		"dispatch.leased", "requestId="+row.RequestID)
}

// queueCounts feeds the room's 排队中 display.
func (svc *roomRemoteService) queueCounts(roomID string) map[string]int {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := svc.db(ctx); err != nil {
		return nil
	}
	counts, err := svc.store.DispatchCounts(ctx, roomID)
	if err != nil {
		return nil
	}
	return counts
}

// runQueuedRemoteTurn persists then waits. The wait is bounded by the
// caller's ctx; the persisted row is not — if the caller gives up (lane
// timeout, host restart), the dispatcher still delivers and the result
// lands in the room.
func (svc *roomRemoteService) runQueuedRemoteTurn(ctx context.Context, deviceID string, req bots.RemoteTurnRequest) (bots.RemoteTurnResult, error) {
	p := svc.peer()
	if p == nil {
		return bots.RemoteTurnResult{}, mobilerelay.ErrPeerOffline
	}
	if _, err := svc.db(ctx); err != nil {
		return bots.RemoteTurnResult{}, err
	}
	wire := roomremote.TurnRequest{
		V: roomremote.ProtocolVersion, Kind: roomremote.KindRoomTurn, RequestID: req.RequestID,
		RoomID: req.RoomID, RoomTitle: req.RoomTitle, BotID: req.BotID, BotSlug: req.BotSlug,
		BotName: req.BotName, Model: req.Model, EphemeralContext: req.EphemeralContext,
		UserText: req.UserText, Files: req.Files,
		FromDeviceID: p.DeviceID(), FromDeviceName: p.DeviceLabel(), Author: req.Author,
	}
	if _, err := svc.store.EnqueueDispatch(ctx, deviceID, wire); err != nil {
		return bots.RemoteTurnResult{}, err
	}
	svc.audit(req.RoomID, deviceID, req.BotID, req.Author, req.Model,
		"dispatch.queued", "requestId="+req.RequestID)
	wait := make(chan roomremote.TurnResult, 1)
	svc.pendingMu.Lock()
	if svc.turnWait == nil {
		svc.turnWait = map[string]chan roomremote.TurnResult{}
	}
	svc.turnWait[req.RequestID] = wait
	svc.pendingMu.Unlock()
	defer func() {
		svc.pendingMu.Lock()
		delete(svc.turnWait, req.RequestID)
		svc.pendingMu.Unlock()
	}()
	svc.wakeDispatcher()
	select {
	case res := <-wait:
		if !res.OK {
			if res.Error == "" {
				res.Error = "remote turn failed"
			}
			return bots.RemoteTurnResult{CostUsd: res.CostUsd}, errors.New(res.Error)
		}
		return bots.RemoteTurnResult{Text: res.Text, Model: res.Model, CostUsd: res.CostUsd}, nil
	case <-ctx.Done():
		// Still queued/leased on disk; say so plainly instead of
		// pretending the order died with this wait.
		return bots.RemoteTurnResult{}, errors.New("queued: dispatch persisted, will deliver when the device is reachable (" + ctx.Err().Error() + ")")
	}
}

// onTurnResult settles a persisted dispatch: delete the row (final ack),
// hand the result to a waiting lane, or post it into the room when the
// lane is gone (host restarted while the order was queued).
func (svc *roomRemoteService) onTurnResult(res roomremote.TurnResult) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	var row *roomremote.DispatchRow
	if _, err := svc.db(ctx); err == nil {
		row, _ = svc.store.GetDispatch(ctx, res.RequestID)
		if row != nil {
			_ = svc.store.DeleteDispatch(ctx, res.RequestID)
		}
	}
	svc.pendingMu.Lock()
	ch := svc.turnWait[res.RequestID]
	delete(svc.turnWait, res.RequestID)
	svc.pendingMu.Unlock()
	if ch != nil {
		select {
		case ch <- res:
		default:
		}
	} else if row != nil && res.OK && svc.s.Bots != nil {
		if !svc.s.Bots.PostRemoteResult(ctx, row.RoomID, row.DeviceID, row.BotID, res.Text, res.Model) {
			log.Printf("[room-remote] recovered result %s could not post to room %s", res.RequestID, row.RoomID)
		}
	}
	if row != nil {
		event := "dispatch.result"
		detail := "requestId=" + res.RequestID
		if !res.OK {
			event = "dispatch.failed"
			detail += " error=" + res.Error
		}
		svc.audit(row.RoomID, row.DeviceID, row.BotID, row.Request.Author, res.Model, event, detail)
		svc.pushRoomSyncSoon(row.RoomID)
	}
	svc.wakeDispatcher()
}
