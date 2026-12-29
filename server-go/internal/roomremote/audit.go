package roomremote

import (
	"context"
	"regexp"
	"strings"
)

// Cross-device audit (stage 3.3): who dispatched/approved what, on which
// device, with which bot and model, when. The host aggregates events
// from member devices; the room can query them. Secrets never enter the
// log: detail strings are redacted for credential-shaped values before
// storage, and callers never pass payloads or join codes.

type AuditRow struct {
	ID        int64  `json:"id"`
	RoomID    string `json:"roomId"`
	DeviceID  string `json:"deviceId"`
	BotID     string `json:"botId,omitempty"`
	Author    string `json:"author,omitempty"`
	Model     string `json:"model,omitempty"`
	Event     string `json:"event"`
	Detail    string `json:"detail,omitempty"`
	CreatedAt string `json:"createdAt"`
}

var auditSecretRE = regexp.MustCompile(`(?i)(api[_-]?key|token|secret|password|passwd|authorization|bearer|code)\s*[:=]\s*\S+`)

// RedactAuditDetail strips credential-shaped values from a detail string.
func RedactAuditDetail(detail string) string {
	out := auditSecretRE.ReplaceAllString(detail, "$1=[redacted]")
	if len(out) > 500 {
		out = out[:500]
	}
	return out
}

// AppendAudit stores one event. Empty roomID is allowed for device-level
// events (e.g. attachment verification) but room queries filter by room.
func (s *Store) AppendAudit(ctx context.Context, row AuditRow) error {
	db, err := s.db()
	if err != nil {
		return err
	}
	if strings.TrimSpace(row.Event) == "" {
		return nil
	}
	at := row.CreatedAt
	if at == "" {
		at = iso(s.clock())
	}
	_, err = db.ExecContext(ctx, `
		INSERT INTO bot_room_audit (room_id, device_id, bot_id, author, model, event, detail, created_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
		row.RoomID, row.DeviceID, row.BotID, row.Author, row.Model,
		row.Event, RedactAuditDetail(row.Detail), at)
	return err
}

// ListAudit returns a room's audit trail, newest first.
func (s *Store) ListAudit(ctx context.Context, roomID string, limit int) ([]AuditRow, error) {
	db, err := s.db()
	if err != nil {
		return nil, err
	}
	if limit <= 0 || limit > 500 {
		limit = 100
	}
	rows, err := db.QueryContext(ctx, `
		SELECT id, room_id, device_id, bot_id, author, model, event, detail, created_at
		FROM bot_room_audit WHERE room_id = ? ORDER BY id DESC LIMIT ?`, roomID, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []AuditRow{}
	for rows.Next() {
		var r AuditRow
		if err := rows.Scan(&r.ID, &r.RoomID, &r.DeviceID, &r.BotID, &r.Author,
			&r.Model, &r.Event, &r.Detail, &r.CreatedAt); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}
