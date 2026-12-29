package roomremote

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"net/url"
	"strings"
	"time"
)

// Connection errors. They are deliberately stable strings because a joining
// device sees them through the peer protocol and the HTTP API.
var (
	ErrConnectionNotFound = errors.New("access connection not found")
	ErrConnectionExpired  = errors.New("access connection expired")
	ErrConnectionRevoked  = errors.New("access connection revoked")
	ErrInvalidJoinLink    = errors.New("invalid access connection link")
)

// Connection is one row of bot_room_connections, without its secret code.
type Connection struct {
	ID             string  `json:"id"`
	RoomThreadID   string  `json:"roomThreadId"`
	Label          string  `json:"label,omitempty"`
	Status         string  `json:"status"` // active | expired | revoked
	CreatedAt      string  `json:"createdAt"`
	ExpiresAt      string  `json:"expiresAt"`
	RevokedAt      *string `json:"revokedAt,omitempty"`
	UsedAt         *string `json:"usedAt,omitempty"`
	UsedByDeviceID *string `json:"usedByDeviceId,omitempty"`
}

// CreatedConnection is a freshly minted connection. Link contains the secret
// code and is shown once; listing connections never returns it.
type CreatedConnection struct {
	Connection
	Link string `json:"connection"`
}

// JoinLink is what another device parses from a room access connection.
type JoinLink struct {
	RelayURL     string
	HostDeviceID string
	RoomThreadID string
	Code         string
}

// Store persists access connections.
type Store struct {
	DB  func() *sql.DB
	Now func() time.Time
	// Dir is the data dir; attachment bytes live under Dir/room_attachments.
	Dir string
}

func (s *Store) clock() time.Time {
	if s != nil && s.Now != nil {
		return s.Now().UTC()
	}
	return time.Now().UTC()
}

func (s *Store) db() (*sql.DB, error) {
	if s == nil || s.DB == nil {
		return nil, errors.New("roomremote: database unavailable")
	}
	db := s.DB()
	if db == nil {
		return nil, errors.New("roomremote: database unavailable")
	}
	return db, nil
}

// EnsureTables creates the access connection table. Remote member rows live
// in the bots package because they belong to the room roster.
func EnsureTables(ctx context.Context, db *sql.DB) error {
	if db == nil {
		return nil
	}
	_, err := db.ExecContext(ctx, `
		CREATE TABLE IF NOT EXISTS bot_room_connections (
			id TEXT PRIMARY KEY,
			room_thread_id TEXT NOT NULL REFERENCES bot_rooms(thread_id) ON DELETE CASCADE,
			label TEXT NOT NULL DEFAULT '',
			code_hash TEXT NOT NULL UNIQUE,
			created_at TEXT NOT NULL,
			expires_at TEXT NOT NULL,
			revoked_at TEXT,
			used_at TEXT,
			used_by_device_id TEXT
		)`)
	if err != nil {
		return err
	}
	if _, err = db.ExecContext(ctx, `CREATE INDEX IF NOT EXISTS idx_bot_room_connections_room ON bot_room_connections(room_thread_id)`); err != nil {
		return err
	}
	if err := ensureJoinedTables(ctx, db); err != nil {
		return err
	}
	if err := ensureDispatchTables(ctx, db); err != nil {
		return err
	}
	if err := ensureAttachmentTables(ctx, db); err != nil {
		return err
	}
	return ensureAuditTables(ctx, db)
}

func randomToken() (string, error) {
	b := make([]byte, 32)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return base64.RawURLEncoding.EncodeToString(b), nil
}

func codeHash(code string) string {
	sum := sha256.Sum256([]byte(strings.TrimSpace(code)))
	return hex.EncodeToString(sum[:])
}

func iso(t time.Time) string { return t.UTC().Format(time.RFC3339Nano) }

func parseISO(s string) time.Time {
	t, _ := time.Parse(time.RFC3339Nano, s)
	return t
}

// BuildJoinLink encodes the host identity and one-time code into a link the
// other device can pass to POST /api/rooms/remote-connections/join.
func BuildJoinLink(relayURL, hostDeviceID, roomThreadID, code string) string {
	q := url.Values{}
	q.Set("relay", strings.TrimRight(strings.TrimSpace(relayURL), "/"))
	q.Set("host", strings.TrimSpace(hostDeviceID))
	q.Set("room", strings.TrimSpace(roomThreadID))
	q.Set("code", strings.TrimSpace(code))
	return "alma-room://join?" + q.Encode()
}

// ParseJoinLink parses the link BuildJoinLink produced.
func ParseJoinLink(raw string) (*JoinLink, error) {
	u, err := url.Parse(strings.TrimSpace(raw))
	if err != nil || u.Scheme != "alma-room" || u.Host != "join" {
		return nil, ErrInvalidJoinLink
	}
	q := u.Query()
	link := &JoinLink{
		RelayURL:     strings.TrimRight(strings.TrimSpace(q.Get("relay")), "/"),
		HostDeviceID: strings.TrimSpace(q.Get("host")),
		RoomThreadID: strings.TrimSpace(q.Get("room")),
		Code:         strings.TrimSpace(q.Get("code")),
	}
	if link.HostDeviceID == "" || link.RoomThreadID == "" || link.Code == "" {
		return nil, ErrInvalidJoinLink
	}
	return link, nil
}

// Create stores a new connection for roomThreadID and returns its secret link
// once. ttl <= 0 uses the caller's default (the route picks 24h).
func (s *Store) Create(ctx context.Context, roomThreadID, label string, ttl time.Duration, relayURL, hostDeviceID string) (*CreatedConnection, error) {
	db, err := s.db()
	if err != nil {
		return nil, err
	}
	if strings.TrimSpace(roomThreadID) == "" {
		return nil, errors.New("roomThreadId is required")
	}
	if ttl <= 0 {
		ttl = 24 * time.Hour
	}
	code, err := randomToken()
	if err != nil {
		return nil, err
	}
	id, err := randomToken()
	if err != nil {
		return nil, err
	}
	now := s.clock()
	expires := now.Add(ttl)
	_, err = db.ExecContext(ctx, `
		INSERT INTO bot_room_connections
			(id, room_thread_id, label, code_hash, created_at, expires_at)
		VALUES (?, ?, ?, ?, ?, ?)`,
		id[:16], roomThreadID, strings.TrimSpace(label), codeHash(code), iso(now), iso(expires),
	)
	if err != nil {
		return nil, err
	}
	c := Connection{
		ID:           id[:16],
		RoomThreadID: roomThreadID,
		Label:        strings.TrimSpace(label),
		Status:       "active",
		CreatedAt:    iso(now),
		ExpiresAt:    iso(expires),
	}
	return &CreatedConnection{
		Connection: c,
		Link:       BuildJoinLink(relayURL, hostDeviceID, roomThreadID, code),
	}, nil
}

func scanConnection(sc interface{ Scan(...any) error }, now time.Time) (Connection, error) {
	var c Connection
	var revoked, used, usedBy sql.NullString
	if err := sc.Scan(&c.ID, &c.RoomThreadID, &c.Label, &c.CreatedAt, &c.ExpiresAt, &revoked, &used, &usedBy); err != nil {
		return c, err
	}
	if revoked.Valid && revoked.String != "" {
		v := revoked.String
		c.RevokedAt = &v
	}
	if used.Valid && used.String != "" {
		v := used.String
		c.UsedAt = &v
	}
	if usedBy.Valid && usedBy.String != "" {
		v := usedBy.String
		c.UsedByDeviceID = &v
	}
	switch {
	case c.RevokedAt != nil:
		c.Status = "revoked"
	case !now.Before(parseISO(c.ExpiresAt)):
		c.Status = "expired"
	default:
		c.Status = "active"
	}
	return c, nil
}

// List returns a room's connections, newest first, never the secret code.
func (s *Store) List(ctx context.Context, roomThreadID string) ([]Connection, error) {
	db, err := s.db()
	if err != nil {
		return nil, err
	}
	rows, err := db.QueryContext(ctx, `
		SELECT id, room_thread_id, label, created_at, expires_at, revoked_at, used_at, used_by_device_id
		FROM bot_room_connections
		WHERE (? = '' OR room_thread_id = ?)
		ORDER BY created_at DESC, rowid DESC`, roomThreadID, roomThreadID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	now := s.clock()
	out := []Connection{}
	for rows.Next() {
		c, err := scanConnection(rows, now)
		if err != nil {
			return nil, err
		}
		out = append(out, c)
	}
	return out, rows.Err()
}

// Revoke marks a connection unusable. Revoking an already revoked one is
// idempotent.
func (s *Store) Revoke(ctx context.Context, roomThreadID, id string) (*Connection, error) {
	db, err := s.db()
	if err != nil {
		return nil, err
	}
	now := s.clock()
	res, err := db.ExecContext(ctx, `
		UPDATE bot_room_connections SET revoked_at = COALESCE(revoked_at, ?)
		WHERE id = ? AND (? = '' OR room_thread_id = ?)`,
		iso(now), id, roomThreadID, roomThreadID)
	if err != nil {
		return nil, err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return nil, ErrConnectionNotFound
	}
	row := db.QueryRowContext(ctx, `
		SELECT id, room_thread_id, label, created_at, expires_at, revoked_at, used_at, used_by_device_id
		FROM bot_room_connections WHERE id = ?`, id)
	c, err := scanConnection(row, now)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, ErrConnectionNotFound
		}
		return nil, err
	}
	return &c, nil
}

// Validate resolves a code to an active connection. Expired and revoked
// connections are returned with their error so callers can name why.
func (s *Store) Validate(ctx context.Context, code string) (*Connection, error) {
	db, err := s.db()
	if err != nil {
		return nil, err
	}
	row := db.QueryRowContext(ctx, `
		SELECT id, room_thread_id, label, created_at, expires_at, revoked_at, used_at, used_by_device_id
		FROM bot_room_connections WHERE code_hash = ?`, codeHash(code))
	c, err := scanConnection(row, s.clock())
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, ErrConnectionNotFound
		}
		return nil, err
	}
	switch c.Status {
	case "revoked":
		return &c, ErrConnectionRevoked
	case "expired":
		return &c, ErrConnectionExpired
	}
	return &c, nil
}

// MarkUsed records which relay-derived device used the connection.
func (s *Store) MarkUsed(ctx context.Context, id, deviceID string) error {
	db, err := s.db()
	if err != nil {
		return err
	}
	_, err = db.ExecContext(ctx, `
		UPDATE bot_room_connections
		SET used_at = COALESCE(used_at, ?), used_by_device_id = ?
		WHERE id = ?`, iso(s.clock()), deviceID, id)
	return err
}

// ValidateRoom checks that the connection's room still exists.
func (s *Store) ValidateRoom(ctx context.Context, roomThreadID string) error {
	db, err := s.db()
	if err != nil {
		return err
	}
	var one int
	if err := db.QueryRowContext(ctx, `SELECT 1 FROM bot_rooms WHERE thread_id = ?`, roomThreadID).Scan(&one); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return fmt.Errorf("bot room not found")
		}
		return err
	}
	return nil
}
