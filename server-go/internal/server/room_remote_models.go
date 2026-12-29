package server

import (
	"context"
	"database/sql"
	"encoding/json"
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

// localModelEntries is this machine's own model list: enabled providers'
// enabled models plus plugin providers', in this machine's
// "provider:model" form with display names where known. It is what a
// person configuring a bot on THIS machine picks from, and what this
// machine answers when a room host asks for a member bot's list.
func (s *Server) localModelEntries(ctx context.Context) []roomremote.ModelEntry {
	seen := map[string]bool{}
	var out []roomremote.ModelEntry
	add := func(key, name, providerName string) {
		key = strings.TrimSpace(key)
		if key == "" || seen[key] {
			return
		}
		seen[key] = true
		if name == "" {
			_, name, _ = strings.Cut(key, ":")
		}
		out = append(out, roomremote.ModelEntry{Key: key, Name: name, ProviderName: providerName})
	}
	if db := s.DB(); db != nil {
		rows, err := db.QueryContext(ctx, `SELECT "id", "name", "enabled", "models", "available_models" FROM "providers" ORDER BY "created_at" DESC`)
		if err == nil {
			defer rows.Close()
			for rows.Next() {
				var id string
				var name, models, offered sql.NullString
				var enabled sql.NullInt64
				if err := rows.Scan(&id, &name, &enabled, &models, &offered); err != nil {
					continue
				}
				if !enabled.Valid || enabled.Int64 == 0 {
					continue
				}
				names := map[string]string{}
				if v, err := jsonx.Parse([]byte(offered.String)); err == nil {
					if list, _ := v.([]any); list != nil {
						for _, m := range list {
							if o, ok := m.(*jsonx.Object); ok {
								mid, _ := o.Val("id").(string)
								mname, _ := o.Val("name").(string)
								if mid != "" && mname != "" {
									names[mid] = mname
								}
							}
						}
					}
				}
				v, err := jsonx.Parse([]byte(models.String))
				if err != nil {
					continue
				}
				list, _ := v.([]any)
				for _, m := range list {
					if mid := modelEntryID(m); mid != "" {
						add(id+":"+mid, names[mid], name.String)
					}
				}
			}
		}
	}
	if s.Bridge != nil {
		if list, err := s.Bridge.PluginModels(ctx); err == nil {
			for _, e := range list {
				o, ok := e.(*jsonx.Object)
				if !ok {
					continue
				}
				pid, _ := o.Val("providerId").(string)
				mid, _ := o.Val("id").(string)
				mname, _ := o.Val("name").(string)
				pname, _ := o.Val("providerName").(string)
				if pid != "" && mid != "" {
					add(pid+":"+mid, mname, pname)
				}
			}
		}
	}
	return out
}

// localModelAvailable reports whether model is in THIS machine's list,
// exact "provider:model" only. Model config is per-device: a pick made
// for another machine (or a bare model id that could match a different
// provider here) must never silently run on this machine's quota.
func (s *Server) localModelAvailable(ctx context.Context, model string) bool {
	model = strings.TrimSpace(model)
	if model == "" || !strings.Contains(model, ":") {
		return false
	}
	for _, e := range s.localModelEntries(ctx) {
		if e.Key == model {
			return true
		}
	}
	return false
}

// fetchRemoteModels asks a member device for its own model list over the
// peer channel, so configuring that device's bot picks from its real
// list. An offline or old-version device is an explicit error, never a
// silently substituted host list.
func (svc *roomRemoteService) fetchRemoteModels(ctx context.Context, deviceID, botID string) ([]roomremote.ModelEntry, error) {
	// Member identity is device+bot and Remote is host-relative: on a
	// member device, its own bot is "remote" in the host roster but local
	// here. Asking itself over the peer channel is the self-peer 502.
	if p := svc.peer(); p != nil && deviceID != "" && deviceID == p.DeviceID() {
		return svc.s.localModelEntries(ctx), nil
	}
	p := svc.peer()
	if p == nil {
		return nil, mobilerelay.ErrPeerOffline
	}
	reqID := fmt.Sprintf("models-%d", time.Now().UnixNano())
	wait := make(chan roomremote.ModelsResult, 1)
	svc.pendingMu.Lock()
	if svc.modelsWait == nil {
		svc.modelsWait = map[string]chan roomremote.ModelsResult{}
	}
	svc.modelsWait[reqID] = wait
	svc.pendingMu.Unlock()
	defer func() {
		svc.pendingMu.Lock()
		delete(svc.modelsWait, reqID)
		svc.pendingMu.Unlock()
	}()
	req := roomremote.ModelsRequest{
		V: roomremote.ProtocolVersion, Kind: roomremote.KindRoomModels,
		RequestID: reqID, BotID: botID,
	}
	if err := svc.sendPeerPayload(ctx, deviceID, "models", req); err != nil {
		return nil, err
	}
	timer := time.NewTimer(20 * time.Second)
	defer timer.Stop()
	select {
	case res := <-wait:
		if !res.OK {
			if res.Error == "" {
				res.Error = "remote device could not list its models"
			}
			return nil, errors.New(res.Error)
		}
		return res.Models, nil
	case <-timer.C:
		return nil, fmt.Errorf("%w: model list timeout (device offline or on an older version)", mobilerelay.ErrPeerOffline)
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (svc *roomRemoteService) resolveModels(res roomremote.ModelsResult) {
	svc.pendingMu.Lock()
	ch := svc.modelsWait[res.RequestID]
	delete(svc.modelsWait, res.RequestID)
	svc.pendingMu.Unlock()
	if ch != nil {
		select {
		case ch <- res:
		default:
		}
	}
}

// handleIncomingModels answers a room host asking for this machine's
// model list.
func (svc *roomRemoteService) handleIncomingModels(pf mobilerelay.PeerFrame, raw []byte) {
	var req roomremote.ModelsRequest
	if err := roomremote.DecodePeer(raw, &req); err != nil {
		log.Printf("[room-remote] models from %s: %v", pf.From, err)
		return
	}
	res := roomremote.ModelsResult{
		V: roomremote.ProtocolVersion, Kind: roomremote.KindRoomModelsResult,
		RequestID: req.RequestID, OK: true,
		Models: svc.s.localModelEntries(context.Background()),
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := svc.sendPeerPayload(ctx, pf.From, "modelsres", res); err != nil {
		log.Printf("[room-remote] models result to %s: %v", pf.From, err)
	}
}

// setMemberModel stores a manual model pick for one room member
// (deviceId+botId), wherever the person is sitting. The roster lives on
// the room host: a hosted room applies it here (host-local member -> its
// bot profile; remote member -> the roster row dispatch carries), a
// mirrored room forwards it to the host and waits for the answer.
func (svc *roomRemoteService) setMemberModel(ctx context.Context, roomID, deviceID, botID, model string) (*bots.BotRoomSummary, error) {
	defer svc.audit(roomID, deviceID, botID, "owner", model, "model.set", "model="+model)
	room, err := svc.s.Bots.GetRoom(ctx, roomID)
	if err != nil || room == nil {
		return nil, fmt.Errorf("Bot room not found")
	}
	if room.JoinedRemote {
		if err := svc.forwardModelSet(ctx, room, deviceID, botID, model); err != nil {
			return nil, err
		}
		svc.updateJoinedMemberModel(ctx, roomID, deviceID, botID, model)
		return svc.s.Bots.GetRoom(ctx, roomID)
	}
	return svc.applyMemberModel(ctx, room, deviceID, botID, model)
}

// applyMemberModel is the host side of a pick.
func (svc *roomRemoteService) applyMemberModel(ctx context.Context, room *bots.BotRoomSummary, deviceID, botID, model string) (*bots.BotRoomSummary, error) {
	model = strings.TrimSpace(model)
	self := ""
	if p := svc.peer(); p != nil {
		self = p.DeviceID()
	}
	for _, m := range room.Members {
		if m.BotID != botID {
			continue
		}
		// Host-local member: device is this machine (or unstamped on
		// rooms from before device stamping). Its pick is its profile.
		if !m.Remote && (deviceID == "" || deviceID == self || deviceID == m.DeviceID) {
			if model != "" && !svc.s.localModelAvailable(ctx, model) {
				return nil, fmt.Errorf("model %s is not available on this device", model)
			}
			in := bots.UpdateBotInput{}
			if model == "" {
				in.ClearModel = true
			} else {
				in.Model = &model
			}
			if _, err := svc.s.Bots.Registry.UpdateBot(ctx, botID, in); err != nil {
				return nil, err
			}
			return svc.s.Bots.GetRoom(ctx, room.ThreadID)
		}
		if m.Remote && m.DeviceID == deviceID {
			return svc.s.Bots.SetRemoteMemberModel(ctx, room.ThreadID, deviceID, botID, model)
		}
	}
	return nil, fmt.Errorf("room member %s:%s not found", deviceID, botID)
}

func (svc *roomRemoteService) forwardModelSet(ctx context.Context, room *bots.BotRoomSummary, deviceID, botID, model string) error {
	if room.HostDeviceID == "" {
		return fmt.Errorf("room host device is unknown")
	}
	reqID := fmt.Sprintf("modelset-%d", time.Now().UnixNano())
	wait := make(chan roomremote.ModelSetResult, 1)
	svc.pendingMu.Lock()
	if svc.modelSetWait == nil {
		svc.modelSetWait = map[string]chan roomremote.ModelSetResult{}
	}
	svc.modelSetWait[reqID] = wait
	svc.pendingMu.Unlock()
	defer func() {
		svc.pendingMu.Lock()
		delete(svc.modelSetWait, reqID)
		svc.pendingMu.Unlock()
	}()
	req := roomremote.ModelSetRequest{
		V: roomremote.ProtocolVersion, Kind: roomremote.KindRoomModelSet,
		RequestID: reqID, RoomID: room.ThreadID, DeviceID: deviceID, BotID: botID, Model: model,
	}
	if err := svc.sendPeerPayload(ctx, room.HostDeviceID, "modelset", req); err != nil {
		return err
	}
	timer := time.NewTimer(20 * time.Second)
	defer timer.Stop()
	select {
	case res := <-wait:
		if !res.OK {
			if res.Error == "" {
				res.Error = "room host could not store the model pick"
			}
			return errors.New(res.Error)
		}
		return nil
	case <-timer.C:
		return fmt.Errorf("%w: model pick timeout (room host offline or on an older version)", mobilerelay.ErrPeerOffline)
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (svc *roomRemoteService) resolveModelSet(res roomremote.ModelSetResult) {
	svc.pendingMu.Lock()
	ch := svc.modelSetWait[res.RequestID]
	delete(svc.modelSetWait, res.RequestID)
	svc.pendingMu.Unlock()
	if ch != nil {
		select {
		case ch <- res:
		default:
		}
	}
}

// handleIncomingModelSet is the host receiving a pick made on a member
// device. Only a device that is itself a member of the room (or the
// target member's device) may set picks in it.
func (svc *roomRemoteService) handleIncomingModelSet(pf mobilerelay.PeerFrame, raw []byte) {
	var req roomremote.ModelSetRequest
	if err := roomremote.DecodePeer(raw, &req); err != nil {
		log.Printf("[room-remote] model set from %s: %v", pf.From, err)
		return
	}
	res := roomremote.ModelSetResult{
		V: roomremote.ProtocolVersion, Kind: roomremote.KindRoomModelSetResult,
		RequestID: req.RequestID,
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	room, err := svc.s.Bots.GetRoom(ctx, req.RoomID)
	if err != nil || room == nil || room.JoinedRemote {
		res.Error = "Bot room not found on this device"
	} else if !roomHasMemberDevice(room, pf.From) && pf.From != req.DeviceID {
		res.Error = "sender is not a member device of this room"
	} else if _, err := svc.applyMemberModel(ctx, room, req.DeviceID, req.BotID, req.Model); err != nil {
		res.Error = err.Error()
	} else {
		res.OK = true
		svc.pushRoomSyncSoon(req.RoomID)
	}
	if err := svc.sendPeerPayload(ctx, pf.From, "modelsetres", res); err != nil {
		log.Printf("[room-remote] model set result to %s: %v", pf.From, err)
	}
}

func roomHasMemberDevice(room *bots.BotRoomSummary, deviceID string) bool {
	for _, m := range room.Members {
		if m.DeviceID != "" && m.DeviceID == deviceID {
			return true
		}
	}
	return false
}

// updateJoinedMemberModel reflects a confirmed pick in the mirrored
// roster snapshot so the chip shows it before the next host sync.
func (svc *roomRemoteService) updateJoinedMemberModel(ctx context.Context, roomID, deviceID, botID, model string) {
	db := svc.s.DB()
	if db == nil {
		return
	}
	var membersJSON string
	if err := db.QueryRowContext(ctx, `SELECT members_json FROM bot_room_joined WHERE thread_id = ? LIMIT 1`, roomID).Scan(&membersJSON); err != nil {
		return
	}
	var members []bots.BotRoomMemberView
	if json.Unmarshal([]byte(membersJSON), &members) != nil {
		return
	}
	for i := range members {
		if members[i].DeviceID == deviceID && members[i].BotID == botID {
			members[i].Model = strings.TrimSpace(model)
		}
	}
	raw, err := json.Marshal(members)
	if err != nil {
		return
	}
	_, _ = db.ExecContext(ctx, `UPDATE bot_room_joined SET members_json = ? WHERE thread_id = ?`, string(raw), roomID)
}
