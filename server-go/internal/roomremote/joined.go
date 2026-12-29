package roomremote

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
)

// JoinedRoom is this device's mirror record of a room hosted elsewhere:
// which host owns it and the last roster/seats snapshot the host sent.
// The room itself also gets a local bot_rooms + chat_threads row (written
// by the server package) so every existing list/open path sees it; this
// table is what marks it as a mirror and carries the snapshot.
type JoinedRoom struct {
	ThreadID     string
	HostDeviceID string
	HostName     string
	Members      []SyncMember
	Participants []SyncParticipant
	UpdatedAt    string
}

func ensureJoinedTables(ctx context.Context, db *sql.DB) error {
	_, err := db.ExecContext(ctx, `
		CREATE TABLE IF NOT EXISTS bot_room_joined (
			thread_id TEXT PRIMARY KEY,
			host_device_id TEXT NOT NULL DEFAULT '',
			host_name TEXT NOT NULL DEFAULT '',
			members_json TEXT NOT NULL DEFAULT '[]',
			participants_json TEXT NOT NULL DEFAULT '[]',
			updated_at TEXT NOT NULL DEFAULT ''
		)`)
	return err
}

// UpsertJoinedRoom stores (or refreshes) one mirror record.
func (s *Store) UpsertJoinedRoom(ctx context.Context, j JoinedRoom) error {
	db, err := s.db()
	if err != nil {
		return err
	}
	if err := ensureJoinedTables(ctx, db); err != nil {
		return err
	}
	members, _ := json.Marshal(j.Members)
	parts, _ := json.Marshal(j.Participants)
	if j.UpdatedAt == "" {
		j.UpdatedAt = iso(s.clock())
	}
	_, err = db.ExecContext(ctx, `
		INSERT INTO bot_room_joined (thread_id, host_device_id, host_name, members_json, participants_json, updated_at)
		VALUES (?, ?, ?, ?, ?, ?)
		ON CONFLICT(thread_id) DO UPDATE SET
			host_device_id = excluded.host_device_id,
			host_name = excluded.host_name,
			members_json = excluded.members_json,
			participants_json = excluded.participants_json,
			updated_at = excluded.updated_at`,
		j.ThreadID, j.HostDeviceID, j.HostName, string(members), string(parts), j.UpdatedAt)
	return err
}

// GetJoinedRoom returns the mirror record for threadID, or nil.
func (s *Store) GetJoinedRoom(ctx context.Context, threadID string) (*JoinedRoom, error) {
	db, err := s.db()
	if err != nil {
		return nil, err
	}
	if err := ensureJoinedTables(ctx, db); err != nil {
		return nil, err
	}
	var j JoinedRoom
	var members, parts string
	err = db.QueryRowContext(ctx, `
		SELECT thread_id, host_device_id, host_name, members_json, participants_json, updated_at
		FROM bot_room_joined WHERE thread_id = ? LIMIT 1`, threadID).
		Scan(&j.ThreadID, &j.HostDeviceID, &j.HostName, &members, &parts, &j.UpdatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	_ = json.Unmarshal([]byte(members), &j.Members)
	_ = json.Unmarshal([]byte(parts), &j.Participants)
	return &j, nil
}
