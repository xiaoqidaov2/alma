package bots

import (
	"context"
	"database/sql"
	"encoding/json"
)

// applyJoinedSnapshot overlays a mirrored room's host snapshot (written by
// the room-remote sync into bot_room_joined) onto the summary. Rooms this
// device hosts have no such row and are untouched.
func applyJoinedSnapshot(ctx context.Context, db *sql.DB, r *BotRoomSummary) {
	var hostID, hostName, membersJSON, partsJSON string
	err := db.QueryRowContext(ctx, `
		SELECT host_device_id, host_name, members_json, participants_json
		FROM bot_room_joined WHERE thread_id = ? LIMIT 1`, r.ThreadID).
		Scan(&hostID, &hostName, &membersJSON, &partsJSON)
	if err != nil {
		return // no mirror row (or table not created yet): a hosted room
	}
	r.JoinedRemote = true
	r.HostDeviceID = hostID
	r.HostName = hostName
	var members []BotRoomMemberView
	if json.Unmarshal([]byte(membersJSON), &members) == nil && len(members) > 0 {
		r.Members = members
	}
	var parts []BotRoomParticipant
	if json.Unmarshal([]byte(partsJSON), &parts) == nil && len(parts) > 0 {
		r.Participants = parts
	}
}
