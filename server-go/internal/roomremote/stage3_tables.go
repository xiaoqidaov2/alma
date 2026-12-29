package roomremote

import (
	"context"
	"database/sql"
)

// Attachment index + audit tables are created alongside the dispatch
// queue so a host upgraded for stage 3.1 already has the schema the later
// stage-3 pieces write to; their logic lives in attachments.go/audit.go.
func ensureAttachmentTables(ctx context.Context, db *sql.DB) error {
	_, err := db.ExecContext(ctx, `
		CREATE TABLE IF NOT EXISTS bot_room_attachments (
			sha256 TEXT PRIMARY KEY,
			size INTEGER NOT NULL,
			media_type TEXT NOT NULL DEFAULT '',
			filename TEXT NOT NULL DEFAULT '',
			created_at TEXT NOT NULL
		)`)
	return err
}

func ensureAuditTables(ctx context.Context, db *sql.DB) error {
	if _, err := db.ExecContext(ctx, `
		CREATE TABLE IF NOT EXISTS bot_room_audit (
			id INTEGER PRIMARY KEY AUTOINCREMENT,
			room_id TEXT NOT NULL,
			device_id TEXT NOT NULL DEFAULT '',
			bot_id TEXT NOT NULL DEFAULT '',
			author TEXT NOT NULL DEFAULT '',
			model TEXT NOT NULL DEFAULT '',
			event TEXT NOT NULL,
			detail TEXT NOT NULL DEFAULT '',
			created_at TEXT NOT NULL
		)`); err != nil {
		return err
	}
	_, err := db.ExecContext(ctx, `CREATE INDEX IF NOT EXISTS idx_bot_room_audit_room ON bot_room_audit(room_id, id)`)
	return err
}
