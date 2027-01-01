package bots

import (
	"strings"
	"testing"
	"time"
)

func TestRemoteMemberCompositeKeyAndSlugCollision(t *testing.T) {
	g := newGroupFixture(t)
	in := RemoteMemberInput{
		DeviceID: "device-company", DeviceName: "company-pc",
		BotID: "dev-bot-1", Slug: "developer", Name: "Company Dev",
		Description: "works on the company PC",
	}
	room, err := g.orch.AddRemoteMember(g.ctx, g.room.ThreadID, in)
	if err != nil {
		t.Fatalf("AddRemoteMember: %v", err)
	}
	var remote *BotRoomMemberView
	for i := range room.Members {
		if room.Members[i].Remote && room.Members[i].BotID == "dev-bot-1" {
			remote = &room.Members[i]
		}
	}
	if remote == nil {
		t.Fatalf("remote member missing: %+v", room.Members)
	}
	if remote.MemberKey != "device-company:dev-bot-1" || remote.DeviceID != "device-company" ||
		remote.DeviceName != "company-pc" || !remote.Remote {
		t.Fatalf("remote member = %+v", remote)
	}
	// The local developer already owns "developer"; the remote bot gets a
	// device-qualified mention slug instead of colliding.
	if remote.Slug != "developer-company-pc" {
		t.Fatalf("collision slug = %q, want developer-company-pc", remote.Slug)
	}
	// A second machine with the same bot slug stays distinct too.
	room, err = g.orch.AddRemoteMember(g.ctx, g.room.ThreadID, RemoteMemberInput{
		DeviceID: "device-cloud", DeviceName: "cloud", BotID: "dev-bot-1", Slug: "developer", Name: "Cloud Dev",
	})
	if err != nil {
		t.Fatal(err)
	}
	slugs := map[string]string{}
	for _, m := range room.Members {
		if m.Remote {
			slugs[m.MemberKey] = m.Slug
		}
	}
	if slugs["device-company:dev-bot-1"] != "developer-company-pc" || slugs["device-cloud:dev-bot-1"] != "developer-cloud" {
		t.Fatalf("remote slugs = %v", slugs)
	}
	// Updating the same remote member keeps its own slug, not a new suffix.
	room, err = g.orch.AddRemoteMember(g.ctx, g.room.ThreadID, RemoteMemberInput{
		DeviceID: "device-company", DeviceName: "company-pc", BotID: "dev-bot-1", Slug: "developer", Name: "Company Dev 2",
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, m := range room.Members {
		if m.MemberKey == "device-company:dev-bot-1" && m.Slug != "developer-company-pc" {
			t.Fatalf("updated slug = %q", m.Slug)
		}
	}
	// Mentions resolve the qualified remote slug to the composite identity.
	members := g.orch.memberProfiles(g.ctx, room)
	got := ExtractMentionedBots("@developer-company-pc 看下", members, "", len(members), false)
	if len(got) != 1 || got[0].ID != "device-company:dev-bot-1" {
		t.Fatalf("mentioned = %+v", got)
	}
	// Removing the remote member leaves local members alone.
	room, err = g.orch.RemoveRemoteMember(g.ctx, g.room.ThreadID, "device-company", "dev-bot-1")
	if err != nil {
		t.Fatal(err)
	}
	for _, m := range room.Members {
		if m.MemberKey == "device-company:dev-bot-1" {
			t.Fatalf("removed remote member still present: %+v", room.Members)
		}
	}
}

func TestRouterIdentityLabelsLoopAndTriage(t *testing.T) {
	g := newGroupFixture(t)
	now := time.Now()
	human := RoomLine{ID: "h", Kind: "human", Text: "@developer 做一下", Seq: 1, At: now}
	botLine := RoomLine{ID: "b", Kind: "bot", BotID: g.dev.ID, Name: "Developer", Slug: "developer", Text: "在做", Seq: 2, At: now}
	router := RoomLine{ID: "r", Kind: "router", Text: "@developer 汇报进度", Seq: 3, At: now}
	remote := RoomLine{ID: "rb", Kind: "bot", BotID: "device-company:dev", Name: "Dev", Slug: "dev-company",
		DeviceID: "device-company", DeviceName: "company-pc", Remote: true, Text: "好了", Seq: 4, At: now}

	if got := roomLineLabel(human); got != "Owner (User)" {
		t.Fatalf("human label = %q", got)
	}
	if got := roomLineLabel(router); got != "Router (小卡皮)" {
		t.Fatalf("router label = %q", got)
	}
	if got := roomLineLabel(remote); !strings.Contains(got, "company-pc") {
		t.Fatalf("remote label = %q", got)
	}
	if idx := lastHumanIndex([]RoomLine{human, botLine, router, remote}); idx != 0 {
		t.Fatalf("lastHumanIndex = %d, router must not reset owner loop", idx)
	}
	since, distinct := roomLoopState([]RoomLine{human, botLine, router, remote})
	if since != 3 || distinct != 3 {
		t.Fatalf("loop state = %d/%d, want 3/3 (bot + router + remote bot)", since, distinct)
	}

	// A router-only unread is agent news, not human attention: triage may
	// suppress it, and never takes the always-actionable human branch.
	g.set(func(h *fakeHost) { h.smallFn = gateFn("", `{"actionable": false, "reason": "noise"}`) })
	routerNoName := RoomLine{ID: "r0", Kind: "router", Text: "进度怎么样", Seq: 3, At: now}
	ok, _, why := g.orch.roomTriageGate(g.ctx, g.host, g.room, g.dev, []RoomLine{human, routerNoName}, []RoomLine{routerNoName}, nil, time.Time{}, "p:m")
	if ok || why != "triage: noise" {
		t.Fatalf("router-only triage = %v %q, want suppressed agent news", ok, why)
	}
	// Router naming a bot is a direct request, still not owner attention.
	ok, note, why := g.orch.roomTriageGate(g.ctx, g.host, g.room, g.dev, []RoomLine{human, router}, []RoomLine{router}, nil, time.Time{}, "p:m")
	if !ok || !strings.Contains(note, "Router") || !strings.Contains(why, "called by") {
		t.Fatalf("router mention triage = %v %q %q", ok, note, why)
	}
	eph := g.orch.buildRoomPromptContext(g.ctx, g.room, g.dev, "", []RoomLine{human, router, remote})
	if !strings.Contains(eph, "Router (小卡皮)") || !strings.Contains(eph, "NOT the owner") || !strings.Contains(eph, "company-pc") {
		t.Fatalf("prompt context missing identity rules:\n%s", eph)
	}
}

func TestOnRouterMessagePostsDistinctKindAndWakesNamedBot(t *testing.T) {
	g := soloFixture(t)
	g.set(func(h *fakeHost) {
		h.turnFn = func(StartBotTurnOpts, <-chan struct{}) (string, string) { return "(no output)", "" }
	})
	id, err := g.orch.OnRouterMessage(g.ctx, g.room.ThreadID, "@developer 看下进度")
	if err != nil {
		t.Fatalf("OnRouterMessage: %v", err)
	}
	if id == "" {
		t.Fatal("no message id")
	}
	waitForCondition(t, 2*time.Second, func() bool { return len(g.turnsOf(g.dev.ID)) == 1 })
	log := g.host.RoomLog(g.ctx, g.room.ThreadID, 20)
	var routerLine *RoomLine
	for i := range log {
		if log[i].ID == id {
			routerLine = &log[i]
		}
	}
	if routerLine == nil || routerLine.Kind != "router" {
		t.Fatalf("router line = %+v, log=%+v", routerLine, log)
	}
	if lastHumanIndex(log) != -1 {
		t.Fatalf("router post reset human index: %+v", log)
	}
	since, _ := roomLoopState(log)
	if since != 1 {
		t.Fatalf("loop count = %d, want router counted as agent", since)
	}
	if got := g.turnsOf(g.dev.ID); len(got) != 1 || !strings.Contains(got[0], "看下进度") {
		t.Fatalf("dev turns = %q", got)
	}
}

// A router dispatch with an attachment stays a router line (never the
// owner/human) and carries the file part for the member dispatch.
func TestOnRouterMessageFilesKeepsRouterKind(t *testing.T) {
	g := soloFixture(t)
	g.set(func(h *fakeHost) {
		h.turnFn = func(StartBotTurnOpts, <-chan struct{}) (string, string) { return "(no output)", "" }
	})
	id, err := g.orch.OnRouterMessageFiles(g.ctx, g.room.ThreadID, "@developer 看附件",
		[]RouterFile{{Filename: "t.txt", MediaType: "text/plain", Sha256: "abc", Size: 3, URL: "http://127.0.0.1/api/gallery/cache/attachment-abc.txt"}})
	if err != nil {
		t.Fatalf("OnRouterMessageFiles: %v", err)
	}
	log := g.host.RoomLog(g.ctx, g.room.ThreadID, 20)
	for _, l := range log {
		if l.ID == id {
			if l.Kind != "router" || len(l.FileParts) != 1 {
				t.Fatalf("router attachment line = %+v", l)
			}
			if lastHumanIndex(log) != -1 {
				t.Fatalf("router attachment counted as human: %+v", log)
			}
			return
		}
	}
	t.Fatalf("router attachment line missing: %+v", log)
}

// A directed Router dispatch reply must post even when the room is past
// the agent loop cap (owner away, bots+router already filled the cap):
// the cap bounds chatter, not dispatch answers.
func TestRouterDispatchReplyPastLoopCap(t *testing.T) {
	g := soloFixture(t)
	g.set(func(h *fakeHost) {
		h.turnFn = func(opts StartBotTurnOpts, _ <-chan struct{}) (string, string) {
			if opts.BotID == g.dev.ID {
				return "派单收到，正在做", ""
			}
			return "(no output)", ""
		}
	})
	author := &BotAuthorMeta{BotID: g.des.ID, Slug: g.des.Slug, Name: g.des.Name}
	for range roomHardLoopCap + 2 {
		g.host.PostRoomMessage(g.ctx, g.room.ThreadID, "进度同步", author, nil, "bot-room")
	}
	if _, err := g.orch.OnRouterMessage(g.ctx, g.room.ThreadID, "@developer 汇报进度"); err != nil {
		t.Fatalf("OnRouterMessage: %v", err)
	}
	waitForCondition(t, 5*time.Second, func() bool {
		for _, p := range g.posts() {
			if strings.Contains(p.text, "派单收到") {
				return true
			}
		}
		return false
	})
}
