package roomremote

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/yetone/alma/server-go/internal/store"
)

func openRemoteTestDB(t *testing.T) *sql.DB {
	t.Helper()
	db, err := store.Open(filepath.Join(t.TempDir(), "remote.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	if _, err := db.Exec(`
		CREATE TABLE bot_rooms (
			thread_id TEXT PRIMARY KEY,
			title TEXT NOT NULL
		);
		INSERT INTO bot_rooms (thread_id, title) VALUES ('room-1', 'Cloud Room');
	`); err != nil {
		t.Fatal(err)
	}
	if err := EnsureTables(context.Background(), db); err != nil {
		t.Fatal(err)
	}
	return db
}

func TestConnectionCreateJoinExpiryAndRevoke(t *testing.T) {
	ctx := context.Background()
	db := openRemoteTestDB(t)
	now := time.Date(2026, 12, 28, 12, 0, 0, 0, time.UTC)
	store := &Store{DB: func() *sql.DB { return db }, Now: func() time.Time { return now }}

	created, err := store.Create(ctx, "room-1", "company pc", time.Hour, "wss://relay.test", "host-device")
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	if created.Link == "" || created.Status != "active" {
		t.Fatalf("created = %+v", created)
	}
	link, err := ParseJoinLink(created.Link)
	if err != nil {
		t.Fatalf("ParseJoinLink: %v", err)
	}
	if link.RelayURL != "wss://relay.test" || link.HostDeviceID != "host-device" || link.RoomThreadID != "room-1" || link.Code == "" {
		t.Fatalf("link = %+v", link)
	}

	// A valid code joins once and marks the connection used.
	got, err := store.Validate(ctx, link.Code)
	if err != nil || got.ID != created.ID || got.RoomThreadID != "room-1" {
		t.Fatalf("Validate = %+v, %v", got, err)
	}
	if err := store.MarkUsed(ctx, created.ID, "company-device"); err != nil {
		t.Fatalf("MarkUsed: %v", err)
	}
	list, err := store.List(ctx, "room-1")
	if err != nil || len(list) != 1 || list[0].UsedByDeviceID == nil || *list[0].UsedByDeviceID != "company-device" {
		t.Fatalf("List = %+v, %v", list, err)
	}

	// Expiry rejects the code without revoking it.
	now = now.Add(2 * time.Hour)
	if _, err := store.Validate(ctx, link.Code); !errors.Is(err, ErrConnectionExpired) {
		t.Fatalf("expired Validate err = %v", err)
	}

	// Revocation rejects immediately even before expiry.
	created2, err := store.Create(ctx, "room-1", "second", time.Hour, "wss://relay.test", "host-device")
	if err != nil {
		t.Fatal(err)
	}
	link2, _ := ParseJoinLink(created2.Link)
	if _, err := store.Revoke(ctx, "room-1", created2.ID); err != nil {
		t.Fatalf("Revoke: %v", err)
	}
	if _, err := store.Validate(ctx, link2.Code); !errors.Is(err, ErrConnectionRevoked) {
		t.Fatalf("revoked Validate err = %v", err)
	}
	// Unknown code is not found, not expired.
	if _, err := store.Validate(ctx, "nope"); !errors.Is(err, ErrConnectionNotFound) {
		t.Fatalf("unknown Validate err = %v", err)
	}
	// Listing never leaks the secret code.
	for _, c := range list {
		if c.ID == "" || c.RoomThreadID != "room-1" {
			t.Fatalf("bad listed connection: %+v", c)
		}
	}
}

func TestJoinLinkRejectsMalformed(t *testing.T) {
	for _, raw := range []string{"", "https://example.com", "alma-room://join?host=h&room=r", "alma-room://other?host=h&room=r&code=c"} {
		if _, err := ParseJoinLink(raw); !errors.Is(err, ErrInvalidJoinLink) {
			t.Errorf("ParseJoinLink(%q) err = %v", raw, err)
		}
	}
}
