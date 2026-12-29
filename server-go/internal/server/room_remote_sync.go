package server

import (
	"context"
	"database/sql"
	"encoding/json"
	"log"
	"strings"
	"time"

	"github.com/yetone/alma/server-go/internal/roomremote"
)

// Room mirror sync: a room hosted on one device must be visible on every
// member device's desktop. The host pushes a snapshot (title, roster,
// seats, recent messages) to each remote member; the member mirrors it
// into local bot_rooms/chat_threads/chat_messages rows plus a
// bot_room_joined record, so the existing sidebar/list/open paths show it.

const syncMessageCap = 80

// buildRoomSync snapshots one hosted room.
func (svc *roomRemoteService) buildRoomSync(ctx context.Context, roomID string) (*roomremote.RoomSync, error) {
	room, err := svc.s.Bots.GetRoom(ctx, roomID)
	if err != nil || room == nil {
		return nil, err
	}
	db, err := svc.db(ctx)
	if err != nil {
		return nil, err
	}
	sync := &roomremote.RoomSync{
		V: roomremote.ProtocolVersion, Kind: roomremote.KindRoomSync,
		RoomID: roomID, Title: room.Title, Description: room.Description,
		UpdatedAt: room.UpdatedAt,
	}
	if p := svc.peer(); p != nil {
		sync.HostDeviceID = p.DeviceID()
		sync.HostName = p.DeviceLabel()
	}
	for _, m := range room.Members {
		sync.Members = append(sync.Members, roomremote.SyncMember{
			BotID: m.BotID, Slug: m.Slug, Name: m.Name, Avatar: m.Avatar,
			Color: m.Color, Role: m.Role, Enabled: m.Enabled,
			MemberKey: m.MemberKey, DeviceID: m.DeviceID,
			DeviceName: m.DeviceName, Remote: m.Remote, Online: m.Online, Model: m.Model,
			PresenceState: m.PresenceState, QueuedCount: m.QueuedCount,
		})
	}
	for _, p := range room.Participants {
		sync.Participants = append(sync.Participants, roomremote.SyncParticipant{
			Kind: p.Kind, Name: p.Name, Online: p.Online,
		})
	}
	var meta sql.NullString
	if db.QueryRowContext(ctx, `SELECT metadata FROM chat_threads WHERE id = ?`, roomID).Scan(&meta) == nil && meta.Valid {
		var md struct {
			ActivePath []string `json:"activePath"`
		}
		if json.Unmarshal([]byte(meta.String), &md) == nil {
			sync.ActivePath = md.ActivePath
		}
	}
	rows, err := db.QueryContext(ctx, `
		SELECT id, COALESCE(parent_id,''), COALESCE(slot_id,''), COALESCE(depth,0),
		       message, COALESCE(metadata,'{}'), COALESCE(timestamp,'')
		FROM chat_messages WHERE thread_id = ?
		ORDER BY timestamp DESC LIMIT ?`, roomID, syncMessageCap)
	if err != nil {
		return sync, nil
	}
	defer rows.Close()
	var msgs []roomremote.SyncMessage
	for rows.Next() {
		var m roomremote.SyncMessage
		if rows.Scan(&m.ID, &m.ParentID, &m.SlotID, &m.Depth, &m.Message, &m.Metadata, &m.Timestamp) == nil {
			msgs = append(msgs, m)
		}
	}
	for i, j := 0, len(msgs)-1; i < j; i, j = i+1, j-1 {
		msgs[i], msgs[j] = msgs[j], msgs[i]
	}
	sync.Messages = msgs
	// Relay payload cap: drop oldest messages until it fits.
	for len(sync.Messages) > 0 {
		if _, err := roomremote.EncodePeer(sync); err == nil {
			break
		}
		sync.Messages = sync.Messages[1:]
	}
	return sync, nil
}

// pushRoomSync sends the snapshot to every remote member device of a room
// this device hosts. Best effort: offline members get the next push.
func (svc *roomRemoteService) pushRoomSync(ctx context.Context, roomID string) {
	if svc.s.Bots == nil {
		return
	}
	room, err := svc.s.Bots.GetRoom(ctx, roomID)
	if err != nil || room == nil || room.JoinedRemote {
		return
	}
	devices := map[string]bool{}
	for _, m := range room.Members {
		if m.Remote && m.DeviceID != "" {
			devices[m.DeviceID] = true
		}
	}
	if len(devices) == 0 {
		return
	}
	sync, err := svc.buildRoomSync(ctx, roomID)
	if err != nil || sync == nil {
		return
	}
	for dev := range devices {
		cctx, cancel := context.WithTimeout(ctx, 15*time.Second)
		if err := svc.sendPeerPayload(cctx, dev, "sync", sync); err != nil {
			log.Printf("[room-remote] sync %s -> %s: %v", roomID, dev, err)
		}
		cancel()
	}
}

// pushRoomSyncAsync pushes right away in the background, for writes that
// are already persisted (a bot reply landing in the room): mirror devices
// must see the reply now, not at the next 60s periodic push — the phone
// (paired to the host) sees it instantly, so the desktop mirror lagging a
// minute reads as "nobody replied".
func (svc *roomRemoteService) pushRoomSyncAsync(roomID string) {
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		svc.pushRoomSync(ctx, roomID)
	}()
}

// pushRoomSyncSoon pushes after a short delay, for writes that land just
// after the triggering call returns (a bot reply being persisted).
func (svc *roomRemoteService) pushRoomSyncSoon(roomID string) {
	go func() {
		time.Sleep(2 * time.Second)
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		svc.pushRoomSync(ctx, roomID)
	}()
}

// syncLoop periodically re-pushes every hosted room with remote members,
// so a member that was offline (or joined before mirrors existed) catches
// up without anyone poking it.
func (svc *roomRemoteService) syncLoop() {
	for {
		time.Sleep(60 * time.Second)
		func() {
			ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
			defer cancel()
			if svc.s.Bots == nil {
				return
			}
			rooms, err := svc.s.Bots.ListRooms(ctx)
			if err != nil {
				return
			}
			for _, r := range rooms {
				if !r.JoinedRemote {
					svc.pushRoomSync(ctx, r.ThreadID)
				}
			}
		}()
	}
}

// handleRoomSync mirrors a host snapshot locally.
func (svc *roomRemoteService) handleRoomSync(raw []byte) {
	var sync roomremote.RoomSync
	if err := roomremote.DecodePeer(raw, &sync); err != nil || sync.RoomID == "" {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if _, err := svc.applyRoomSync(ctx, &sync); err != nil {
		log.Printf("[room-remote] apply sync %s: %v", sync.RoomID, err)
	}
}

// applyRoomSync mirrors one host snapshot and reports whether the room
// list a client shows changed (new mirror, or title/host/roster/seats
// moved), so callers broadcast room_state_changed only then — the host
// re-pushes every minute and an unchanged snapshot must not make every
// desktop reload its bots/rooms list each time.
func (svc *roomRemoteService) applyRoomSync(ctx context.Context, sync *roomremote.RoomSync) (bool, error) {
	db, err := svc.db(ctx)
	if err != nil {
		return false, err
	}
	now := time.Now().UTC().Format("2006-01-02T15:04:05.000Z")
	title := strings.TrimSpace(sync.Title)
	if title == "" {
		title = "Room"
	}
	changed := false
	var oldTitle string
	if err := db.QueryRowContext(ctx,
		`SELECT title FROM bot_rooms WHERE thread_id = ? LIMIT 1`, sync.RoomID).Scan(&oldTitle); err != nil || oldTitle != title {
		changed = true // no mirror row yet, or the room was renamed
	}
	if old, err := svc.store.GetJoinedRoom(ctx, sync.RoomID); err != nil || old == nil ||
		old.HostDeviceID != sync.HostDeviceID || old.HostName != sync.HostName ||
		!sameJSON(old.Members, sync.Members) || !sameJSON(old.Participants, sync.Participants) {
		changed = true
	}
	meta := map[string]any{"botRoom": true, "joinedRemote": true, "hostName": sync.HostName}
	if len(sync.ActivePath) > 0 {
		meta["activePath"] = sync.ActivePath
	}
	metaJSON, _ := json.Marshal(meta)
	if _, err := db.ExecContext(ctx, `
		INSERT INTO chat_threads (id, title, metadata, created_at, updated_at)
		VALUES (?, ?, ?, ?, ?)
		ON CONFLICT(id) DO UPDATE SET title = excluded.title,
			metadata = excluded.metadata, updated_at = excluded.updated_at`,
		sync.RoomID, title, string(metaJSON), now, now); err != nil {
		return false, err
	}
	if _, err := db.ExecContext(ctx, `
		INSERT INTO bot_rooms (thread_id, title, description, mode, lead_bot_id,
			max_consecutive_turns, budget_usd, spent_usd, paused, pause_reason,
			active_goal_id, created_at, updated_at)
		VALUES (?, ?, ?, 'group', NULL, 8, NULL, 0, 0, NULL, NULL, ?, ?)
		ON CONFLICT(thread_id) DO UPDATE SET title = excluded.title,
			description = excluded.description, updated_at = excluded.updated_at`,
		sync.RoomID, title, sync.Description, now, now); err != nil {
		return false, err
	}
	for _, m := range sync.Messages {
		if m.ID == "" || m.Message == "" {
			continue
		}
		if _, err := db.ExecContext(ctx, `
			INSERT INTO chat_messages (id, thread_id, parent_id, slot_id, depth, message, timestamp, metadata, created_at, updated_at)
			VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
			ON CONFLICT(id) DO UPDATE SET message = excluded.message,
				metadata = excluded.metadata, timestamp = excluded.timestamp`,
			m.ID, sync.RoomID, nullStr(m.ParentID), nullStr(m.SlotID), m.Depth,
			svc.rewriteSyncAttachments(m.Message, sync.RoomID), nullStr(m.Timestamp), m.Metadata, tsOr(m.Timestamp, now), tsOr(m.Timestamp, now)); err != nil {
			return false, err
		}
	}
	if err := svc.store.UpsertJoinedRoom(ctx, roomremote.JoinedRoom{
		ThreadID: sync.RoomID, HostDeviceID: sync.HostDeviceID,
		HostName: sync.HostName, Members: sync.Members,
		Participants: sync.Participants, UpdatedAt: sync.UpdatedAt,
	}); err != nil {
		return false, err
	}
	if svc.s.Threads != nil {
		_ = svc.s.Threads.Broadcast(ctx, "thread_updated",
			map[string]any{"id": sync.RoomID, "title": title, "metadata": json.RawMessage(metaJSON)}, nil)
		// The desktop's Rooms group reads the rooms list, which it only
		// reloads on room_state_changed. thread_updated alone landed the
		// mirror in the plain chat list (no #, no member count) until
		// the next restart.
		if changed {
			_ = svc.s.Threads.Broadcast(ctx, "room_state_changed",
				map[string]any{"threadId": sync.RoomID}, nil)
		}
	}
	return changed, nil
}

// sameJSON reports whether two roster/seat snapshots serialize alike,
// treating nil and empty as the same.
func sameJSON(a, b any) bool {
	aj, _ := json.Marshal(a)
	bj, _ := json.Marshal(b)
	if string(aj) == "null" {
		aj = []byte("[]")
	}
	if string(bj) == "null" {
		bj = []byte("[]")
	}
	return string(aj) == string(bj)
}

func tsOr(ts, fallback string) string {
	if ts != "" {
		return ts
	}
	return fallback
}

func nullStr(s string) any {
	if s == "" {
		return nil
	}
	return s
}

// joinedHost returns the mirror record when roomID is hosted elsewhere.
func (svc *roomRemoteService) joinedHost(ctx context.Context, roomID string) *roomremote.JoinedRoom {
	if svc == nil || svc.store == nil {
		return nil
	}
	if _, err := svc.db(ctx); err != nil {
		return nil
	}
	j, err := svc.store.GetJoinedRoom(ctx, roomID)
	if err != nil {
		return nil
	}
	return j
}

// forwardRoomUserMessage sends an owner message typed on this mirror to
// the host. Reports whether the room is a mirror at all.
func (svc *roomRemoteService) forwardRoomUserMessage(ctx context.Context, roomID, text, clientID string) bool {
	j := svc.joinedHost(ctx, roomID)
	if j == nil || j.HostDeviceID == "" {
		return false
	}
	msg := roomremote.UserMessage{
		V: roomremote.ProtocolVersion, Kind: roomremote.KindRoomUserMessage,
		RoomID: roomID, Text: text, ClientID: clientID,
	}
	cctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	if err := svc.sendPeerPayload(cctx, j.HostDeviceID, "usermsg", msg); err != nil {
		log.Printf("[room-remote] forward user message %s: %v", roomID, err)
	}
	return true
}

// handleRoomUserMessage persists a forwarded owner message on the host.
func (svc *roomRemoteService) handleRoomUserMessage(raw []byte) {
	var msg roomremote.UserMessage
	if err := roomremote.DecodePeer(raw, &msg); err != nil || msg.RoomID == "" || strings.TrimSpace(msg.Text) == "" {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if _, err := svc.s.sendRoomUserMessageID(ctx, msg.RoomID, strings.TrimSpace(msg.Text), msg.ClientID); err != nil {
		log.Printf("[room-remote] user message %s: %v", msg.RoomID, err)
		return
	}
	svc.pushRoomSyncSoon(msg.RoomID)
}
