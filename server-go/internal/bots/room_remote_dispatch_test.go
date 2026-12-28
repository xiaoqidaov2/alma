package bots

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"
)

type fakeRemoteRunner struct {
	mu   sync.Mutex
	reqs []RemoteTurnRequest
	fn   func(RemoteTurnRequest) (RemoteTurnResult, error)
}

func (f *fakeRemoteRunner) RunRemoteBotTurn(ctx context.Context, deviceID string, req RemoteTurnRequest) (RemoteTurnResult, error) {
	f.mu.Lock()
	f.reqs = append(f.reqs, req)
	fn := f.fn
	f.mu.Unlock()
	if fn != nil {
		return fn(req)
	}
	return RemoteTurnResult{Text: "remote done"}, nil
}

func (f *fakeRemoteRunner) requests() []RemoteTurnRequest {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]RemoteTurnRequest(nil), f.reqs...)
}

func TestRemoteBotTurnForwardsAndWritesBack(t *testing.T) {
	g := newGroupFixture(t)
	g.set(func(h *fakeHost) {
		h.turnFn = func(StartBotTurnOpts, <-chan struct{}) (string, string) { return "(no output)", "" }
	})
	room, err := g.orch.AddRemoteMember(g.ctx, g.room.ThreadID, RemoteMemberInput{
		DeviceID: "device-company", DeviceName: "company-pc",
		BotID: "remote-dev", Slug: "developer", Name: "Company Dev", Description: "company machine",
	})
	if err != nil {
		t.Fatal(err)
	}
	var slug string
	for _, m := range room.Members {
		if m.MemberKey == "device-company:remote-dev" {
			slug = m.Slug
		}
	}
	if slug == "" {
		t.Fatal("remote slug missing")
	}
	runner := &fakeRemoteRunner{fn: func(req RemoteTurnRequest) (RemoteTurnResult, error) {
		return RemoteTurnResult{Text: "done on company PC", Model: "magpie:deepseek", CostUsd: 0.02}, nil
	}}
	g.orch.SetRemoteRunner(runner)
	g.host.human("@" + slug + " 帮我跑测试")
	if err := g.orch.OnUserMessage(g.ctx, g.room.ThreadID, "", "@"+slug+" 帮我跑测试"); err != nil {
		t.Fatalf("OnUserMessage: %v", err)
	}
	waitForCondition(t, 3*time.Second, func() bool {
		for _, p := range g.posts() {
			if p.text == "done on company PC" {
				return true
			}
		}
		return false
	})
	reqs := runner.requests()
	if len(reqs) != 1 {
		t.Fatalf("remote requests = %d, want 1", len(reqs))
	}
	req := reqs[0]
	if req.DeviceID != "device-company" || req.BotID != "remote-dev" || req.RoomID != g.room.ThreadID ||
		!strings.Contains(req.UserText, "帮我跑测试") || req.RequestID == "" {
		t.Fatalf("remote request = %+v", req)
	}
	if !strings.Contains(req.EphemeralContext, "company-pc") {
		t.Fatalf("remote prompt missing device context:\n%s", req.EphemeralContext)
	}
	// The local lane was never started for the remote member.
	for _, tr := range g.turns() {
		if tr.BotID == "device-company:remote-dev" {
			t.Fatalf("remote member ran locally: %+v", tr)
		}
	}
	// The written-back message carries remote device identity.
	log := g.host.RoomLog(g.ctx, g.room.ThreadID, 20)
	var found *RoomLine
	for i := range log {
		if log[i].Text == "done on company PC" {
			found = &log[i]
		}
	}
	if found == nil || !found.Remote || found.DeviceName != "company-pc" || found.BotID != "device-company:remote-dev" {
		t.Fatalf("written-back line = %+v", found)
	}
}

func TestRunLocalBotTurnExecutesHiddenLane(t *testing.T) {
	g := newGroupFixture(t)
	lane, err := g.host.CreateRoomLane(g.ctx, g.room.ThreadID, g.dev.ID, "Remote lane", "")
	if err != nil {
		t.Fatal(err)
	}
	g.set(func(h *fakeHost) {
		h.turnFn = func(opts StartBotTurnOpts, stop <-chan struct{}) (string, string) {
			if opts.ThreadID != lane || opts.RoomThreadID != "remote-room" || opts.UserText != "hello remote" {
				return "", "unexpected opts"
			}
			return "local answer", ""
		}
	})
	text, errText, _, _ := g.orch.RunLocalBotTurn(g.ctx, StartBotTurnOpts{
		ThreadID: lane, BotID: g.dev.ID, RoomThreadID: "remote-room", Source: "bot-room", UserText: "hello remote",
	})
	if errText != "" || text != "local answer" {
		t.Fatalf("RunLocalBotTurn = %q, %q", text, errText)
	}
}

func TestRemoteBotOfflineReportsErrorNotSuccess(t *testing.T) {
	g := newGroupFixture(t)
	g.set(func(h *fakeHost) {
		h.turnFn = func(StartBotTurnOpts, <-chan struct{}) (string, string) { return "(no output)", "" }
	})
	room, err := g.orch.AddRemoteMember(g.ctx, g.room.ThreadID, RemoteMemberInput{
		DeviceID: "device-offline", DeviceName: "offline-pc", BotID: "remote-dev", Slug: "developer", Name: "Offline Dev",
	})
	if err != nil {
		t.Fatal(err)
	}
	var slug string
	for _, m := range room.Members {
		if m.MemberKey == "device-offline:remote-dev" {
			slug = m.Slug
		}
	}
	runner := &fakeRemoteRunner{fn: func(RemoteTurnRequest) (RemoteTurnResult, error) {
		return RemoteTurnResult{}, errors.New("offline: relay peererr")
	}}
	g.orch.SetRemoteRunner(runner)
	g.host.human("@" + slug + " 跑一下")
	if err := g.orch.OnUserMessage(g.ctx, g.room.ThreadID, "", "@"+slug+" 跑一下"); err != nil {
		t.Fatal(err)
	}
	waitForCondition(t, 3*time.Second, func() bool {
		g.host.mu.Lock()
		defer g.host.mu.Unlock()
		for _, p := range g.host.posted {
			if p.source == "room-system" && strings.Contains(p.text, "can't reply") && strings.Contains(p.text, "offline") {
				return true
			}
		}
		return false
	})
	if got := g.posts(); len(got) != 0 {
		t.Fatalf("offline remote turn produced a bot post: %+v", got)
	}
}
