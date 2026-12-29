package server

import (
	"context"
	"log"
	"time"

	"github.com/yetone/alma/server-go/internal/mobilerelay"
	"github.com/yetone/alma/server-go/internal/roomremote"
)

// audit records one cross-device event locally. On the host this is the
// room's aggregated trail; on a member it is that device's own record,
// forwarded to the host with forwardAudit.
func (svc *roomRemoteService) audit(roomID, deviceID, botID, author, model, event, detail string) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if _, err := svc.db(ctx); err != nil {
		return
	}
	if err := svc.store.AppendAudit(ctx, roomremote.AuditRow{
		RoomID: roomID, DeviceID: deviceID, BotID: botID, Author: author,
		Model: model, Event: event, Detail: detail,
	}); err != nil {
		log.Printf("[room-remote] audit %s: %v", event, err)
	}
}

// forwardAudit sends a member-side event to the room host for aggregation.
// Best effort: the local record already exists if the host is unreachable.
func (svc *roomRemoteService) forwardAudit(roomID, botID, author, model, event, detail, hostDeviceID string) {
	if hostDeviceID == "" {
		return
	}
	if p := svc.peer(); p != nil && p.DeviceID() == hostDeviceID {
		return // we are the host; local record is the aggregate
	}
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = svc.sendPeerPayload(ctx, hostDeviceID, "audit", roomremote.AuditEvent{
			V: roomremote.ProtocolVersion, Kind: roomremote.KindRoomAuditEvent,
			RoomID: roomID, BotID: botID, Author: author, Model: model,
			Event: event, Detail: roomremote.RedactAuditDetail(detail),
			At: time.Now().UTC().Format(time.RFC3339Nano),
		})
	}()
}

// handleAuditEvent aggregates a member's event on the host. DeviceID is
// the relay-authenticated sender, never the payload's claim.
func (svc *roomRemoteService) handleAuditEvent(pf mobilerelay.PeerFrame, raw []byte) {
	var ev roomremote.AuditEvent
	if roomremote.DecodePeer(raw, &ev) != nil || ev.Event == "" {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if _, err := svc.db(ctx); err != nil {
		return
	}
	_ = svc.store.AppendAudit(ctx, roomremote.AuditRow{
		RoomID: ev.RoomID, DeviceID: pf.From, BotID: ev.BotID, Author: ev.Author,
		Model: ev.Model, Event: ev.Event, Detail: ev.Detail, CreatedAt: ev.At,
	})
}
