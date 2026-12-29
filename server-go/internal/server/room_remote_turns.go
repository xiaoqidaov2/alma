package server

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log"
	"strings"
	"time"

	"github.com/yetone/alma/server-go/internal/bots"
	"github.com/yetone/alma/server-go/internal/jsonx"
	"github.com/yetone/alma/server-go/internal/mobilerelay"
	"github.com/yetone/alma/server-go/internal/roomremote"
)

// RunRemoteBotTurn sends a room turn to the member's computer and waits for
// its result. The relay peerack only proves delivery; the actual answer is
// the room.turn.result payload.
func (svc *roomRemoteService) RunRemoteBotTurn(ctx context.Context, deviceID string, req bots.RemoteTurnRequest) (bots.RemoteTurnResult, error) {
	p := svc.peer()
	if p == nil {
		return bots.RemoteTurnResult{}, mobilerelay.ErrPeerOffline
	}
	wire := roomremote.TurnRequest{
		V: roomremote.ProtocolVersion, Kind: roomremote.KindRoomTurn, RequestID: req.RequestID,
		RoomID: req.RoomID, RoomTitle: req.RoomTitle, BotID: req.BotID, BotSlug: req.BotSlug, BotName: req.BotName, Model: req.Model,
		EphemeralContext: req.EphemeralContext, UserText: req.UserText, Files: req.Files,
		FromDeviceID: p.DeviceID(), FromDeviceName: p.DeviceLabel(),
	}
	wait := make(chan roomremote.TurnResult, 1)
	svc.pendingMu.Lock()
	svc.turnWait[req.RequestID] = wait
	svc.pendingMu.Unlock()
	defer func() {
		svc.pendingMu.Lock()
		delete(svc.turnWait, req.RequestID)
		svc.pendingMu.Unlock()
	}()
	if err := svc.sendPeerPayload(ctx, deviceID, "turn", wire); err != nil {
		return bots.RemoteTurnResult{}, err
	}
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
		return bots.RemoteTurnResult{}, ctx.Err()
	}
}

func (svc *roomRemoteService) handleIncomingTurn(pf mobilerelay.PeerFrame, raw []byte) {
	var req roomremote.TurnRequest
	if err := roomremote.DecodePeer(raw, &req); err != nil {
		log.Printf("[room-remote] turn from %s: %v", pf.From, err)
		return
	}
	if strings.TrimSpace(req.RequestID) == "" || strings.TrimSpace(req.BotID) == "" {
		return
	}
	req.FromDeviceID = pf.From
	if pf.Device != "" {
		req.FromDeviceName = pf.Device
	}
	to := pf.From
	_, err := svc.queue.Submit(req, func(res roomremote.TurnResult) {
		go func() {
			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()
			if err := svc.sendPeerPayload(ctx, to, "turnres", res); err != nil {
				log.Printf("[room-remote] turn result to %s: %v", to, err)
			}
		}()
	})
	if err != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		_ = svc.sendPeerPayload(ctx, to, "turnres", roomremote.TurnResult{
			V: roomremote.ProtocolVersion, Kind: roomremote.KindRoomTurnResult,
			RequestID: req.RequestID, OK: false, Error: err.Error(),
		})
	}
}

// executeLocalTurn runs the requested bot on this computer's own model/tools
// in a hidden lane thread, returning only the answer text.
func (svc *roomRemoteService) executeLocalTurn(ctx context.Context, req roomremote.TurnRequest) (roomremote.TurnResult, error) {
	res := roomremote.TurnResult{V: roomremote.ProtocolVersion, Kind: roomremote.KindRoomTurnResult, RequestID: req.RequestID}
	if svc.s.Bots == nil {
		return res, errors.New("bots unavailable")
	}
	bot, err := svc.s.Bots.Registry.GetBot(ctx, req.BotID)
	if err != nil {
		return res, err
	}
	if bot == nil {
		return res, fmt.Errorf("unknown local bot: %s", req.BotID)
	}
	if !bot.Enabled {
		return res, fmt.Errorf("bot %s is disabled", bot.Name)
	}
	if svc.s.Bots.Registry.IsOverBudget(bot) {
		return res, fmt.Errorf("bot %s reached its daily budget", bot.Name)
	}
	lane, err := svc.remoteLaneThread(ctx, req, bot)
	if err != nil {
		return res, err
	}
	// The manually picked model wins: the one the host dispatched with,
	// else this bot's own profile model on this machine. A picked model
	// that does not exist here is an explicit error, never a silent
	// fall-back to whatever the lane used last time.
	model := strings.TrimSpace(req.Model)
	if model == "" && bot.Model != nil {
		model = strings.TrimSpace(*bot.Model)
	}
	if model != "" && !svc.s.localModelAvailable(ctx, model) {
		return res, fmt.Errorf("model %s is not available on this device", model)
	}
	if model != "" {
		if db := svc.s.DB(); db != nil {
			// Keep the hidden lane thread on the picked model so a
			// model change applies to the very next turn.
			_, _ = db.ExecContext(ctx, `UPDATE chat_threads SET model = ? WHERE id = ?`, model, lane)
		}
	}
	// While this turn runs, its approval cards forward to the room host
	// (room_remote_approvals.go).
	endTurn := svc.beginActiveTurn(req.RoomID, activeTurnRoute{
		hostDeviceID: req.FromDeviceID, botID: bot.ID, botName: bot.Name,
	})
	defer endTurn()
	text, errText, ranModel, cost := svc.s.Bots.RunLocalBotTurn(ctx, bots.StartBotTurnOpts{
		ThreadID: lane, BotID: bot.ID, RoomThreadID: req.RoomID, Model: model,
		Source: "bot-room", EphemeralContext: req.EphemeralContext, UserText: req.UserText, FileParts: req.Files,
	})
	if errText != "" {
		return res, errors.New(errText)
	}
	res.OK = true
	res.Text = text
	res.Model = ranModel
	if res.Model == "" {
		res.Model = model
	}
	res.CostUsd = cost
	return res, nil
}

func (svc *roomRemoteService) remoteLaneThread(ctx context.Context, req roomremote.TurnRequest, bot *bots.BotProfile) (string, error) {
	db, err := svc.db(ctx)
	if err != nil {
		return "", err
	}
	var lane string
	err = db.QueryRowContext(ctx, `
		SELECT id FROM chat_threads
		WHERE json_valid(metadata)
		  AND json_extract(metadata, '$.remoteLane.roomThreadId') = ?
		  AND json_extract(metadata, '$.remoteLane.botId') = ?
		ORDER BY created_at DESC LIMIT 1`, req.RoomID, req.BotID).Scan(&lane)
	if err == nil && lane != "" {
		return lane, nil
	}
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return "", err
	}
	meta := jsonx.NewObject()
	meta.Set("teamChannel", true)
	bl := jsonx.NewObject()
	bl.Set("botId", bot.ID)
	bl.Set("roomThreadId", "remote:"+req.RoomID)
	bl.Set("remote", true)
	meta.Set("botLane", bl)
	rl := jsonx.NewObject()
	rl.Set("roomThreadId", req.RoomID)
	rl.Set("botId", bot.ID)
	meta.Set("remoteLane", rl)
	title := fmt.Sprintf("Remote lane · %s · %s", bot.Name, req.RoomTitle)
	return svc.s.createThreadForBots(ctx, title, "", meta)
}

func (svc *roomRemoteService) handleIncomingJoin(pf mobilerelay.PeerFrame, raw []byte) {
	var req roomremote.JoinRequest
	if err := roomremote.DecodePeer(raw, &req); err != nil {
		log.Printf("[room-remote] join from %s: %v", pf.From, err)
		return
	}
	out := roomremote.JoinResult{V: roomremote.ProtocolVersion, Kind: roomremote.KindRoomJoinResult, RequestID: req.RequestID}
	reply := func() {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		if err := svc.sendPeerPayload(ctx, pf.From, "joinres", out); err != nil {
			log.Printf("[room-remote] join result to %s: %v", pf.From, err)
		}
	}
	if _, err := svc.db(context.Background()); err != nil {
		out.Error = err.Error()
		reply()
		return
	}
	conn, err := svc.store.Validate(context.Background(), req.Code)
	if err != nil {
		out.Error = err.Error()
		reply()
		return
	}
	if req.RoomID != "" && req.RoomID != conn.RoomThreadID {
		out.Error = "access connection is for another room"
		reply()
		return
	}
	if err := svc.store.ValidateRoom(context.Background(), conn.RoomThreadID); err != nil {
		out.Error = err.Error()
		reply()
		return
	}
	if len(req.Bots) == 0 {
		out.Error = "no bots offered"
		reply()
		return
	}
	deviceName := strings.TrimSpace(pf.Device)
	if deviceName == "" {
		deviceName = strings.TrimSpace(req.DeviceName)
	}
	ins := make([]bots.RemoteMemberInput, 0, len(req.Bots))
	for _, b := range req.Bots {
		if strings.TrimSpace(b.BotID) == "" {
			continue
		}
		in := bots.RemoteMemberInput{
			DeviceID: pf.From, DeviceName: deviceName, BotID: b.BotID, Slug: b.Slug,
			Name: b.Name, Avatar: b.Avatar, Color: b.Color, Description: b.Description, Enabled: &b.Enabled,
		}
		if b.Model != "" {
			m := b.Model
			in.Model = &m
		}
		ins = append(ins, in)
	}
	if len(ins) == 0 {
		out.Error = "no valid bots offered"
		reply()
		return
	}
	members, err := svc.s.Bots.AddRemoteMembers(context.Background(), conn.RoomThreadID, ins)
	if err != nil {
		out.Error = err.Error()
		reply()
		return
	}
	if err := svc.store.MarkUsed(context.Background(), conn.ID, pf.From); err != nil {
		log.Printf("[room-remote] mark connection %s used: %v", conn.ID, err)
	}
	out.OK = true
	out.RoomThreadID = conn.RoomThreadID
	if p := svc.peer(); p != nil {
		out.HostDeviceID = p.DeviceID()
		out.HostName = p.DeviceLabel()
	}
	if room, _ := svc.s.Bots.GetRoom(context.Background(), conn.RoomThreadID); room != nil {
		out.RoomTitle = room.Title
	}
	for _, m := range members {
		out.Members = append(out.Members, roomremote.JoinedMember{
			DeviceID: m.DeviceID, DeviceName: m.DeviceName, BotID: m.BotID,
			MemberKey: m.MemberKey, Slug: m.Slug, Name: m.Name,
		})
	}
	reply()
	go svc.pushRoomSync(context.Background(), conn.RoomThreadID)
}
