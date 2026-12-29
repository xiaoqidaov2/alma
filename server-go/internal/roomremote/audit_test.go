package roomremote

import (
	"context"
	"path/filepath"
	"strings"
	"testing"
)

func TestAuditAppendListRedact(t *testing.T) {
	ctx := context.Background()
	s := dispatchTestStore(t, filepath.Join(t.TempDir(), "au.db"))
	if err := s.AppendAudit(ctx, AuditRow{
		RoomID: "room-1", DeviceID: "company-device", BotID: "dev-1",
		Author: "room:company-alma", Model: "magpie:cctq/gpt-6.2-sol",
		Event: "dispatch.result", Detail: "requestId=r1 api_key=sk-secret123 token: abc",
	}); err != nil {
		t.Fatal(err)
	}
	rows, err := s.ListAudit(ctx, "room-1", 10)
	if err != nil || len(rows) != 1 {
		t.Fatalf("rows=%+v err=%v", rows, err)
	}
	r := rows[0]
	if r.DeviceID != "company-device" || r.BotID != "dev-1" || r.Model == "" || r.CreatedAt == "" {
		t.Fatalf("row=%+v", r)
	}
	if strings.Contains(r.Detail, "sk-secret123") || strings.Contains(r.Detail, "abc") {
		t.Fatalf("secret leaked into audit detail: %q", r.Detail)
	}
}
