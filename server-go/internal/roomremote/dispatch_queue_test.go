package roomremote

import (
	"context"
	"database/sql"
	"path/filepath"
	"testing"
	"time"

	_ "github.com/ncruces/go-sqlite3/driver"
)

func dispatchTestStore(t *testing.T, path string) *Store {
	t.Helper()
	db, err := sql.Open("sqlite3", path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	if err := EnsureTables(context.Background(), db); err != nil {
		t.Fatal(err)
	}
	return &Store{DB: func() *sql.DB { return db }}
}

func TestDispatchQueuePersistLeaseAckDelete(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "q.db")
	// bot_rooms FK target for connections table is not needed by queue,
	// but EnsureTables creates connections referencing it; sqlite FKs
	// are off by default, matching production open flags.
	s := dispatchTestStore(t, path)
	mk := func(id string) TurnRequest {
		return TurnRequest{V: 1, Kind: KindRoomTurn, RequestID: id, RoomID: "room-1", BotID: "dev-1", UserText: "hi " + id}
	}
	for _, id := range []string{"r1", "r2"} {
		if _, err := s.EnqueueDispatch(ctx, "company-device", mk(id)); err != nil {
			t.Fatal(err)
		}
	}
	// Duplicate enqueue is a no-op.
	if _, err := s.EnqueueDispatch(ctx, "company-device", mk("r1")); err != nil {
		t.Fatal(err)
	}
	if rows, _ := s.ListDispatch(ctx, "room-1"); len(rows) != 2 {
		t.Fatalf("rows=%d want 2", len(rows))
	}
	// Lease: one bot, one order.
	ok, err := s.ClaimDispatch(ctx, "r1", time.Minute)
	if err != nil || !ok {
		t.Fatalf("claim r1 = %v %v", ok, err)
	}
	ok, err = s.ClaimDispatch(ctx, "r2", time.Minute)
	if err != nil || ok {
		t.Fatalf("claim r2 while r1 leased = %v %v, want refused", ok, err)
	}
	if err := s.MarkDispatchAcked(ctx, "r1"); err != nil {
		t.Fatal(err)
	}
	// Restart recovery: a fresh Store over the same file sees the rows.
	s2 := dispatchTestStore(t, path)
	rows, err := s2.ListDispatch(ctx, "room-1")
	if err != nil || len(rows) != 2 || rows[0].State != DispatchAcked || rows[0].Request.UserText != "hi r1" {
		t.Fatalf("after restart rows=%+v err=%v", rows, err)
	}
	// Result ack deletes; then r2 can lease.
	if err := s2.DeleteDispatch(ctx, "r1"); err != nil {
		t.Fatal(err)
	}
	ok, err = s2.ClaimDispatch(ctx, "r2", time.Minute)
	if err != nil || !ok {
		t.Fatalf("claim r2 after r1 done = %v %v", ok, err)
	}
	// Send failure releases back to queued with the reason kept.
	if err := s2.ReleaseDispatch(ctx, "r2", "peer offline"); err != nil {
		t.Fatal(err)
	}
	row, _ := s2.GetDispatch(ctx, "r2")
	if row.State != DispatchQueued || row.LastError != "peer offline" || row.Attempts != 1 {
		t.Fatalf("released row=%+v", row)
	}
	counts, _ := s2.DispatchCounts(ctx, "room-1")
	if counts["company-device:dev-1"] != 1 {
		t.Fatalf("counts=%v", counts)
	}
}

func TestDispatchLeaseExpiryRequeues(t *testing.T) {
	ctx := context.Background()
	s := dispatchTestStore(t, filepath.Join(t.TempDir(), "q.db"))
	now := time.Now().UTC()
	s.Now = func() time.Time { return now }
	req := TurnRequest{V: 1, Kind: KindRoomTurn, RequestID: "r1", RoomID: "room-1", BotID: "dev-1"}
	if _, err := s.EnqueueDispatch(ctx, "company-device", req); err != nil {
		t.Fatal(err)
	}
	if ok, _ := s.ClaimDispatch(ctx, "r1", time.Minute); !ok {
		t.Fatal("claim failed")
	}
	now = now.Add(2 * time.Minute)
	n, err := s.ExpireDispatchLeases(ctx)
	if err != nil || n != 1 {
		t.Fatalf("expire=%d %v", n, err)
	}
	row, _ := s.GetDispatch(ctx, "r1")
	if row.State != DispatchQueued {
		t.Fatalf("state=%s want queued", row.State)
	}
}
