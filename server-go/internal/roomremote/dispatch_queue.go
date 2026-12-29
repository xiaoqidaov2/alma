package roomremote

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strings"
	"time"
)

// Host-side persistent dispatch queue (stage 3.1).
//
// A room turn for a remote member is written to disk on the host before it
// is sent. If the member device is offline, the relay drops, or the host
// restarts, the row survives and the dispatcher re-sends it when the peer
// is reachable again. The row is deleted only when the turn result comes
// back (the final ack); the peer's turn-ack merely marks it delivered, so
// a peer that crashes mid-turn does not lose the order.
//
// Lease rule: at most one leased/acked row per (room, device, bot)
// composite key — one bot runs one order at a time, the rest wait queued
// in FIFO order. A lease that expires without a result returns to queued
// and is re-sent; the peer dedups by requestId, so a re-send of a turn
// that actually ran returns its cached result instead of running twice.

const (
	DispatchQueued = "queued"
	DispatchLeased = "leased" // sent, waiting for the peer's ack
	DispatchAcked  = "acked"  // peer accepted, waiting for the result
)

// DispatchRow is one persisted host dispatch.
type DispatchRow struct {
	RequestID  string      `json:"requestId"`
	RoomID     string      `json:"roomId"`
	DeviceID   string      `json:"deviceId"`
	BotID      string      `json:"botId"`
	State      string      `json:"state"`
	Attempts   int         `json:"attempts"`
	LastError  string      `json:"lastError,omitempty"`
	CreatedAt  string      `json:"createdAt"`
	UpdatedAt  string      `json:"updatedAt"`
	LeaseUntil string      `json:"leaseUntil,omitempty"`
	Request    TurnRequest `json:"-"`
}

func ensureDispatchTables(ctx context.Context, db *sql.DB) error {
	if _, err := db.ExecContext(ctx, `
		CREATE TABLE IF NOT EXISTS bot_room_dispatch_queue (
			request_id TEXT PRIMARY KEY,
			room_id TEXT NOT NULL,
			device_id TEXT NOT NULL,
			bot_id TEXT NOT NULL,
			state TEXT NOT NULL DEFAULT 'queued',
			payload TEXT NOT NULL,
			attempts INTEGER NOT NULL DEFAULT 0,
			last_error TEXT NOT NULL DEFAULT '',
			lease_until TEXT NOT NULL DEFAULT '',
			created_at TEXT NOT NULL,
			updated_at TEXT NOT NULL
		)`); err != nil {
		return err
	}
	_, err := db.ExecContext(ctx, `CREATE INDEX IF NOT EXISTS idx_bot_room_dispatch_room ON bot_room_dispatch_queue(room_id, device_id, bot_id, created_at)`)
	return err
}

// EnqueueDispatch persists a turn for (room, device, bot). Re-enqueueing
// the same requestId is a no-op that returns the existing row.
func (s *Store) EnqueueDispatch(ctx context.Context, deviceID string, req TurnRequest) (*DispatchRow, error) {
	db, err := s.db()
	if err != nil {
		return nil, err
	}
	if strings.TrimSpace(req.RequestID) == "" || strings.TrimSpace(req.RoomID) == "" ||
		strings.TrimSpace(deviceID) == "" || strings.TrimSpace(req.BotID) == "" {
		return nil, errors.New("dispatch requires requestId, roomId, deviceId and botId")
	}
	payload, err := json.Marshal(req)
	if err != nil {
		return nil, err
	}
	now := iso(s.clock())
	if _, err := db.ExecContext(ctx, `
		INSERT OR IGNORE INTO bot_room_dispatch_queue
			(request_id, room_id, device_id, bot_id, state, payload, created_at, updated_at)
		VALUES (?, ?, ?, ?, 'queued', ?, ?, ?)`,
		req.RequestID, req.RoomID, deviceID, req.BotID, string(payload), now, now); err != nil {
		return nil, err
	}
	return s.GetDispatch(ctx, req.RequestID)
}

func scanDispatch(sc interface{ Scan(...any) error }) (*DispatchRow, error) {
	var r DispatchRow
	var payload string
	if err := sc.Scan(&r.RequestID, &r.RoomID, &r.DeviceID, &r.BotID, &r.State,
		&payload, &r.Attempts, &r.LastError, &r.LeaseUntil, &r.CreatedAt, &r.UpdatedAt); err != nil {
		return nil, err
	}
	if err := json.Unmarshal([]byte(payload), &r.Request); err != nil {
		return nil, err
	}
	return &r, nil
}

const dispatchCols = `request_id, room_id, device_id, bot_id, state, payload, attempts, last_error, lease_until, created_at, updated_at`

// GetDispatch returns one row, or (nil, nil) when it is gone (acked+done).
func (s *Store) GetDispatch(ctx context.Context, requestID string) (*DispatchRow, error) {
	db, err := s.db()
	if err != nil {
		return nil, err
	}
	row, err := scanDispatch(db.QueryRowContext(ctx,
		`SELECT `+dispatchCols+` FROM bot_room_dispatch_queue WHERE request_id = ?`, requestID))
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	return row, err
}

// ListDispatch returns rows oldest first; roomID "" means every room.
func (s *Store) ListDispatch(ctx context.Context, roomID string) ([]DispatchRow, error) {
	db, err := s.db()
	if err != nil {
		return nil, err
	}
	rows, err := db.QueryContext(ctx, `
		SELECT `+dispatchCols+` FROM bot_room_dispatch_queue
		WHERE (? = '' OR room_id = ?)
		ORDER BY created_at ASC, rowid ASC`, roomID, roomID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []DispatchRow{}
	for rows.Next() {
		r, err := scanDispatch(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, *r)
	}
	return out, rows.Err()
}

// ClaimDispatch leases a queued row for sending. It fails (false) when
// another row for the same room+device+bot already holds the lease.
func (s *Store) ClaimDispatch(ctx context.Context, requestID string, leaseTTL time.Duration) (bool, error) {
	db, err := s.db()
	if err != nil {
		return false, err
	}
	if leaseTTL <= 0 {
		leaseTTL = 12 * time.Minute
	}
	now := s.clock()
	res, err := db.ExecContext(ctx, `
		UPDATE bot_room_dispatch_queue
		SET state = 'leased', attempts = attempts + 1, lease_until = ?, updated_at = ?
		WHERE request_id = ? AND state = 'queued'
		  AND NOT EXISTS (
			SELECT 1 FROM bot_room_dispatch_queue other
			WHERE other.room_id = bot_room_dispatch_queue.room_id
			  AND other.device_id = bot_room_dispatch_queue.device_id
			  AND other.bot_id = bot_room_dispatch_queue.bot_id
			  AND other.request_id != bot_room_dispatch_queue.request_id
			  AND other.state IN ('leased', 'acked')
		  )`, iso(now.Add(leaseTTL)), iso(now), requestID)
	if err != nil {
		return false, err
	}
	n, _ := res.RowsAffected()
	return n == 1, nil
}

// MarkDispatchAcked records the peer's turn-ack (delivered, not done).
func (s *Store) MarkDispatchAcked(ctx context.Context, requestID string) error {
	db, err := s.db()
	if err != nil {
		return err
	}
	_, err = db.ExecContext(ctx, `
		UPDATE bot_room_dispatch_queue SET state = 'acked', updated_at = ?
		WHERE request_id = ? AND state = 'leased'`, iso(s.clock()), requestID)
	return err
}

// ReleaseDispatch returns a leased row to queued after a send failure, so
// the dispatcher retries it instead of the order being lost.
func (s *Store) ReleaseDispatch(ctx context.Context, requestID, lastError string) error {
	db, err := s.db()
	if err != nil {
		return err
	}
	_, err = db.ExecContext(ctx, `
		UPDATE bot_room_dispatch_queue
		SET state = 'queued', lease_until = '', last_error = ?, updated_at = ?
		WHERE request_id = ? AND state IN ('leased', 'acked')`,
		lastError, iso(s.clock()), requestID)
	return err
}

// DeleteDispatch removes a row after its result arrived (the final ack).
func (s *Store) DeleteDispatch(ctx context.Context, requestID string) error {
	db, err := s.db()
	if err != nil {
		return err
	}
	_, err = db.ExecContext(ctx, `DELETE FROM bot_room_dispatch_queue WHERE request_id = ?`, requestID)
	return err
}

// ExpireDispatchLeases returns leased/acked rows past their lease to
// queued for re-send. Returns how many were expired.
func (s *Store) ExpireDispatchLeases(ctx context.Context) (int, error) {
	db, err := s.db()
	if err != nil {
		return 0, err
	}
	now := iso(s.clock())
	res, err := db.ExecContext(ctx, `
		UPDATE bot_room_dispatch_queue
		SET state = 'queued', lease_until = '', last_error = 'lease expired, will resend', updated_at = ?
		WHERE state IN ('leased', 'acked') AND lease_until != '' AND lease_until < ?`, now, now)
	if err != nil {
		return 0, err
	}
	n, _ := res.RowsAffected()
	return int(n), nil
}

// DispatchCounts counts waiting rows per member key (deviceId:botId) in a
// room, for the room's queued-status display.
func (s *Store) DispatchCounts(ctx context.Context, roomID string) (map[string]int, error) {
	db, err := s.db()
	if err != nil {
		return nil, err
	}
	rows, err := db.QueryContext(ctx, `
		SELECT device_id, bot_id, COUNT(*) FROM bot_room_dispatch_queue
		WHERE room_id = ? GROUP BY device_id, bot_id`, roomID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[string]int{}
	for rows.Next() {
		var dev, bot string
		var n int
		if err := rows.Scan(&dev, &bot, &n); err != nil {
			return nil, err
		}
		out[dev+":"+bot] = n
	}
	return out, rows.Err()
}
