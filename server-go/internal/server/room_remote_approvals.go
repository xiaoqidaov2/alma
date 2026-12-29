package server

import (
	"context"
	"encoding/json"
	"log"
	"strings"
	"time"

	"github.com/yetone/alma/server-go/internal/jsonx"
	"github.com/yetone/alma/server-go/internal/mobilerelay"
	"github.com/yetone/alma/server-go/internal/roomremote"
)

// Tool approvals for remote room members.
//
// A remote member thinks on its own computer, so its Bash/run_script/ACP
// approval card is raised by that computer's dispatcher and, before this,
// could only be answered there — a dispatched turn asking to look at a
// folder sat "thinking" in the room until someone walked to that machine.
// Now the member's computer forwards the card over the relay peer link to
// the room's host, which raises the same card under the room thread: the
// owner answers it in the room (phone or desktop connected to the host),
// and the answer travels back to settle the member's card. The local card
// stays answerable too; whichever side answers first settles both.

type approvalRoute struct {
	hostDeviceID string // where a forwarded card's answer comes from
	roomID       string
	botID        string
	botName      string
}

type injectedApproval struct {
	fromDeviceID string // the member computer that forwarded the card
	roomID       string
}

// activeTurnRoute is one remote turn executing on this computer, keyed by
// room: an approval card raised in its hidden lane names the room
// ("remote:<roomId>" via shownThread), and this says which host to
// forward it to. Concurrent members of one room share the host, so the
// route is the same whoever asked; botName is only the card's label.
type activeTurnRoute struct {
	hostDeviceID string
	botID        string
	botName      string
	refs         int
}

func (svc *roomRemoteService) beginActiveTurn(roomID string, route activeTurnRoute) func() {
	svc.approvalMu.Lock()
	if svc.activeTurns == nil {
		svc.activeTurns = map[string]*activeTurnRoute{}
	}
	if cur, ok := svc.activeTurns[roomID]; ok {
		cur.refs++
	} else {
		route.refs = 1
		svc.activeTurns[roomID] = &route
	}
	svc.approvalMu.Unlock()
	return func() {
		svc.approvalMu.Lock()
		if cur, ok := svc.activeTurns[roomID]; ok {
			cur.refs--
			if cur.refs <= 0 {
				delete(svc.activeTurns, roomID)
			}
		}
		svc.approvalMu.Unlock()
	}
}

func (svc *roomRemoteService) activeRoute(roomID string) (activeTurnRoute, bool) {
	svc.approvalMu.Lock()
	defer svc.approvalMu.Unlock()
	r, ok := svc.activeTurns[roomID]
	if !ok {
		return activeTurnRoute{}, false
	}
	return *r, true
}

// watchApprovals subscribes to this computer's approval cards: a card
// raised in a remote member's lane is forwarded to the room host, and its
// local resolution is forwarded too so the host's copy dismisses.
func (svc *roomRemoteService) watchApprovals() {
	if svc.s.Approvals == nil {
		return
	}
	svc.s.Approvals.RemoteApprover = func(shownThreadID string) bool {
		roomID, isRemote := strings.CutPrefix(shownThreadID, "remote:")
		if !isRemote {
			return false
		}
		route, ok := svc.activeRoute(roomID)
		return ok && route.hostDeviceID != ""
	}
	svc.s.Approvals.Subscribe(func(event []byte) {
		v, err := jsonx.Parse(event)
		if err != nil {
			return
		}
		ev, ok := jsonx.AsObject(v)
		if !ok {
			return
		}
		switch ev.Val("type") {
		case "show":
			req, ok := jsonx.AsObject(ev.Val("request"))
			if ok {
				go svc.forwardApproval(req)
			}
		case "resolved":
			dec, ok := jsonx.AsObject(ev.Val("decision"))
			if ok {
				go svc.forwardApprovalResolved(dec)
			}
		}
	})
}

func (svc *roomRemoteService) forwardApproval(req *jsonx.Object) {
	threadID, _ := req.Val("threadId").(string)
	roomID, isRemote := strings.CutPrefix(threadID, "remote:")
	if !isRemote || roomID == "" {
		return
	}
	requestID, _ := req.Val("requestId").(string)
	if requestID == "" {
		return
	}
	route, ok := svc.activeRoute(roomID)
	if !ok || route.hostDeviceID == "" {
		// No live remote turn for this room (a stale lane asking outside
		// a dispatch): the card stays local-only, as before.
		return
	}
	svc.approvalMu.Lock()
	if svc.forwardedApprovals == nil {
		svc.forwardedApprovals = map[string]approvalRoute{}
	}
	if _, dup := svc.forwardedApprovals[requestID]; dup {
		svc.approvalMu.Unlock()
		return
	}
	svc.forwardedApprovals[requestID] = approvalRoute{
		hostDeviceID: route.hostDeviceID, roomID: roomID, botID: route.botID, botName: route.botName,
	}
	svc.approvalMu.Unlock()

	raw := jsonx.Marshal(req)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	err := svc.sendPeerPayload(ctx, route.hostDeviceID, "approval", roomremote.ApprovalRequest{
		V: roomremote.ProtocolVersion, Kind: roomremote.KindRoomApprovalRequest,
		RequestID: requestID, RoomID: roomID, BotID: route.botID, BotName: route.botName,
		Request: json.RawMessage(raw),
	})
	if err != nil {
		// Host unreachable: the local card is still answerable; forget
		// the route so a later resolution is not forwarded into the void.
		log.Printf("[room-remote] forward approval %s to %s: %v", requestID, route.hostDeviceID, err)
		svc.approvalMu.Lock()
		delete(svc.forwardedApprovals, requestID)
		svc.approvalMu.Unlock()
	}
}

func (svc *roomRemoteService) forwardApprovalResolved(dec *jsonx.Object) {
	requestID, _ := dec.Val("requestId").(string)
	if requestID == "" {
		return
	}
	svc.approvalMu.Lock()
	route, ok := svc.forwardedApprovals[requestID]
	if ok {
		delete(svc.forwardedApprovals, requestID)
	}
	svc.approvalMu.Unlock()
	if !ok {
		return
	}
	res := roomremote.ApprovalResult{
		V: roomremote.ProtocolVersion, Kind: roomremote.KindRoomApprovalResult,
		RequestID: requestID, RoomID: route.roomID,
	}
	res.Approved, _ = dec.Val("approved").(bool)
	res.Action, _ = dec.Val("action").(string)
	res.Reason, _ = dec.Val("reason").(string)
	if s, ok := dec.Val("denyReason").(string); ok {
		res.DenyReason = &s
	}
	if res.Action == "" {
		res.Action = "deny"
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := svc.sendPeerPayload(ctx, route.hostDeviceID, "approvalres", res); err != nil {
		log.Printf("[room-remote] approval resolution %s to %s: %v", requestID, route.hostDeviceID, err)
	}
}

// handleIncomingApproval raises a member's forwarded card under the room
// on this (host) computer and sends the owner's answer back. Only a
// device that is actually a remote member of the room may inject a card.
func (svc *roomRemoteService) handleIncomingApproval(pf mobilerelay.PeerFrame, raw []byte) {
	var in roomremote.ApprovalRequest
	if err := roomremote.DecodePeer(raw, &in); err != nil {
		log.Printf("[room-remote] approval from %s: %v", pf.From, err)
		return
	}
	if in.RequestID == "" || in.RoomID == "" || len(in.Request) == 0 || svc.s.Approvals == nil || svc.s.Bots == nil {
		return
	}
	room, err := svc.s.Bots.GetRoom(context.Background(), in.RoomID)
	if err != nil || room == nil {
		log.Printf("[room-remote] approval %s for unknown room %s from %s", in.RequestID, in.RoomID, pf.From)
		return
	}
	memberName, memberDevice := "", ""
	for _, m := range room.Members {
		if m.Remote && m.DeviceID == pf.From {
			memberName, memberDevice = m.Name, m.DeviceName
			break
		}
	}
	if memberName == "" {
		log.Printf("[room-remote] approval %s from %s rejected: not a remote member of %s", in.RequestID, pf.From, in.RoomID)
		return
	}
	svc.audit(in.RoomID, pf.From, in.BotID, in.BotName, "", "approval.request",
		"requestId="+in.RequestID)
	v, err := jsonx.Parse(in.Request)
	if err != nil {
		return
	}
	req, ok := jsonx.AsObject(v)
	if !ok {
		return
	}
	req.Set("requestId", in.RequestID)
	// The card belongs to the room here, so it shows over the room's
	// composer on the owner's phone/desktop connected to this host.
	req.Set("threadId", in.RoomID)
	deviceName := pf.Device
	if deviceName == "" {
		deviceName = memberDevice
	}
	label := memberName
	if deviceName != "" {
		label = memberName + " · " + deviceName
	}
	if title, _ := req.Val("title").(string); title != "" {
		req.Set("title", label+"："+title)
	} else {
		req.Set("title", label+" 请求批准")
	}
	meta, _ := jsonx.AsObject(req.Val("metadata"))
	if meta == nil {
		meta = jsonx.NewObject()
		req.Set("metadata", meta)
	}
	meta.Set("remoteApproval", true)
	meta.Set("remoteDeviceId", pf.From)
	if deviceName != "" {
		meta.Set("remoteDeviceName", deviceName)
	}
	// The card's description line names the device the tool would run
	// on, so the owner never approves a command blind to where it runs.
	from := "来自 " + label + "（远程设备）"
	if desc, _ := meta.Val("description").(string); desc != "" {
		meta.Set("description", from+"\n"+desc)
	} else {
		meta.Set("description", from)
	}

	svc.approvalMu.Lock()
	if svc.injectedApprovals == nil {
		svc.injectedApprovals = map[string]injectedApproval{}
	}
	svc.injectedApprovals[in.RequestID] = injectedApproval{fromDeviceID: pf.From, roomID: in.RoomID}
	svc.approvalMu.Unlock()

	timeout := time.Duration(in.TimeoutMs) * time.Millisecond
	dec := svc.s.Approvals.Inject(context.Background(), req, timeout)

	svc.approvalMu.Lock()
	delete(svc.injectedApprovals, in.RequestID)
	svc.approvalMu.Unlock()

	res := roomremote.ApprovalResult{
		V: roomremote.ProtocolVersion, Kind: roomremote.KindRoomApprovalResult,
		RequestID: in.RequestID, RoomID: in.RoomID,
		Approved: dec.Approved, Action: dec.Action, Reason: dec.Reason, DenyReason: dec.DenyReason,
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := svc.sendPeerPayload(ctx, pf.From, "approvalres", res); err != nil {
		log.Printf("[room-remote] approval answer %s to %s: %v", in.RequestID, pf.From, err)
	}
}

// handleIncomingApprovalResult settles a local card from the other side's
// answer: on the member computer, the host owner's decision; on the host,
// the member computer's local resolution dismissing the injected copy.
// Only cards this computer forwarded (or injected) from that exact device
// are settled — a peer cannot approve arbitrary local cards.
func (svc *roomRemoteService) handleIncomingApprovalResult(pf mobilerelay.PeerFrame, raw []byte) {
	var res roomremote.ApprovalResult
	if err := roomremote.DecodePeer(raw, &res); err != nil || res.RequestID == "" || svc.s.Approvals == nil {
		return
	}
	svc.approvalMu.Lock()
	fwd, wasForwarded := svc.forwardedApprovals[res.RequestID]
	inj, wasInjected := svc.injectedApprovals[res.RequestID]
	svc.approvalMu.Unlock()
	switch {
	case wasForwarded && fwd.hostDeviceID == pf.From:
		// The room owner answered on the host. Respond settles the local
		// card; its resolved event forwards back and dismisses the
		// host's copy (already settled there, so it no-ops).
	case wasInjected && inj.fromDeviceID == pf.From:
		// Answered (or timed out) on the member computer: dismiss the
		// room copy. Inject then returns and sends the answer back,
		// which no-ops on the member side.
	default:
		log.Printf("[room-remote] approval result %s from %s ignored: not a card exchanged with that device", res.RequestID, pf.From)
		return
	}
	action := res.Action
	switch action {
	case "allow_once", "allow_always", "deny", "deny_with_reason":
	default:
		if res.Approved {
			action = "allow_once"
		} else {
			action = "deny"
		}
	}
	resp := jsonx.NewObject()
	resp.Set("action", action)
	if res.DenyReason != nil {
		resp.Set("reason", *res.DenyReason)
	}
	svc.audit(res.RoomID, pf.From, "", "owner", "", "approval.result",
		"requestId="+res.RequestID+" action="+action)
	svc.s.Approvals.Respond(res.RequestID, resp)
}
