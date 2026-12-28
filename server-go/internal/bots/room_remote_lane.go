package bots

import (
	"context"
	"fmt"
	stdlog "log"
	"strings"
	"time"
)

// runRemoteLane is runLane for a member on another computer: the room's
// triage, prompt and commit gate stay here; only the model turn is forwarded
// to the member's own machine, and its answer is written back to the room.
func (o *Orchestrator) runRemoteLane(ctx context.Context, host RoomHost, r *roomRunner, room *BotRoomSummary, bot *BotProfile, note string, log []RoomLine, seen int64, fresh, resumed bool) {
	slot := &roomSlot{sem: o.bigSem}
	if err := slot.acquire(ctx); err != nil {
		return
	}
	defer slot.release()
	if err := o.pacer.gate(ctx); err != nil {
		return
	}
	log = host.RoomLog(ctx, r.room, roomLogWindow)
	delta, newest, files := roomDelta(room, bot, log, seen, fresh)
	if delta == "" {
		return
	}
	o.mu.Lock()
	prevSeen := r.seen
	r.seen = max(r.seen, newest)
	r.fresh = false
	r.thinking = true
	r.thinkingAt = time.Now()
	o.mu.Unlock()
	o.syncRoomGenerating(r.room)
	o.emitRoomChanged(context.WithoutCancel(ctx), r.room)
	defer func() {
		o.mu.Lock()
		r.thinking = false
		o.mu.Unlock()
		o.syncRoomGenerating(r.room)
		o.emitRoomChanged(context.Background(), r.room)
	}()
	defer o.roomBudgetSpent(context.WithoutCancel(ctx), host, r.room)

	eph := o.buildRoomPromptContext(ctx, room, bot, note, log)
	for first := true; ; first = false {
		out, cost := o.remoteLaneTurn(ctx, host, r, room, bot, eph, delta, files)
		if cost > 0 {
			o.recordRemoteSpend(context.WithoutCancel(ctx), r.room, cost)
		}
		o.mu.Lock()
		if out.err != "" {
			r.seen = prevSeen
			if first {
				r.fresh = fresh
			}
		} else {
			r.unsent = 0
			r.resumed = false
		}
		o.mu.Unlock()
		if out.cancelled || ctx.Err() != nil {
			stdlog.Printf("[Room] %s in %s: remote turn stopped", bot.Slug, r.room)
			return
		}
		if out.err != "" {
			o.remoteLaneFailed(ctx, host, r, room, bot, out.err)
			return
		}
		o.pacer.onOk()
		hold := o.commitLane(ctx, host, r, room, bot, out.text, out.model(""))
		if hold == nil {
			return
		}
		if _, stop := o.roomBudgetSpent(context.WithoutCancel(ctx), host, r.room); stop {
			return
		}
		slot.release()
		if err := o.roomHeldPause(ctx, r, hold.held); err != nil {
			return
		}
		if err := slot.acquire(ctx); err != nil {
			return
		}
		if err := o.pacer.gate(ctx); err != nil {
			return
		}
		log = host.RoomLog(ctx, r.room, roomLogWindow)
		follow, followFiles := o.roomHeldFollow(r, bot, hold, log)
		eph = o.buildRoomPromptContext(ctx, room, bot, note, log)
		delta, files = follow, followFiles
	}
}

func (o *Orchestrator) remoteLaneTurn(ctx context.Context, host RoomHost, r *roomRunner, room *BotRoomSummary, bot *BotProfile, eph, delta string, files []any) (laneOutcome, float64) {
	runner := o.getRemoteRunner()
	if runner == nil {
		return laneOutcome{err: "remote transport is not configured", unsent: true}, 0
	}
	req := RemoteTurnRequest{
		RequestID:        remoteRequestID(),
		RoomID:           room.ThreadID,
		RoomTitle:        room.Title,
		BotID:            bot.RemoteBotID,
		BotSlug:          bot.Slug,
		BotName:          bot.Name,
		EphemeralContext: eph,
		UserText:         delta,
		Files:            files,
		DeviceID:         bot.DeviceID,
	}
	if req.BotID == "" {
		req.BotID = bot.ID
	}
	rctx, cancel := context.WithTimeout(ctx, remoteTurnTimeout)
	defer cancel()
	o.setInCall(r, true)
	defer o.setInCall(r, false)
	res, err := runner.RunRemoteBotTurn(rctx, bot.DeviceID, req)
	if err != nil {
		return laneOutcome{err: err.Error()}, 0
	}
	if strings.TrimSpace(res.Error) != "" {
		return laneOutcome{err: res.Error}, res.CostUsd
	}
	return laneOutcome{text: res.Text}, res.CostUsd
}

func (o *Orchestrator) remoteLaneFailed(ctx context.Context, host RoomHost, r *roomRunner, room *BotRoomSummary, bot *BotProfile, errText string) {
	o.mu.Lock()
	st := o.roomStateLocked(room.ThreadID)
	notice := time.Since(st.errAt) > 5*time.Second
	if notice {
		st.errAt = time.Now()
	}
	o.mu.Unlock()
	stdlog.Printf("[Room] %s in %s: remote turn failed: %s", bot.Slug, room.ThreadID, firstLine(errText))
	if notice {
		host.PostRoomMessage(context.WithoutCancel(ctx), room.ThreadID,
			fmt.Sprintf("%s can't reply: %s", bot.Name, firstLine(errText)),
			nil, map[string]any{"type": "message", "status": "error", "title": bot.Name, "botId": bot.ID, "deviceId": bot.DeviceID}, "room-system")
	}
}

func remoteRequestID() string {
	return fmt.Sprintf("rt-%s-%d", shortID(), time.Now().UnixNano())
}

// RunLocalBotTurn runs one bot turn synchronously in a hidden lane thread
// (used by a target device executing a room turn forwarded over peer).
func (o *Orchestrator) RunLocalBotTurn(ctx context.Context, opts StartBotTurnOpts) (text, errText, model string, cost float64) {
	host := o.getHost()
	if host == nil {
		return "", "room orchestrator is not ready", "", 0
	}
	out := o.laneTurn(ctx, host, opts)
	if out.cancelled {
		return "", "turn stopped", "", 0
	}
	if out.err != "" {
		return "", out.err, "", 0
	}
	if out.data != nil {
		cost = turnCost(ctx, host, out.data)
	}
	return out.text, "", out.model(opts.Model), cost
}
