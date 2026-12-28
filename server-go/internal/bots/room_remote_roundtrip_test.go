package bots

import (
	"context"
	"strings"
	"testing"
	"time"
)

// localBridgeRunner stands in for the relay peer transport: it hands the
// source room's turn to a second orchestrator (the "company computer") and
// returns that device's local bot answer.
type localBridgeRunner struct {
	target *groupFixture
	lane   string
}

func (r *localBridgeRunner) RunRemoteBotTurn(ctx context.Context, deviceID string, req RemoteTurnRequest) (RemoteTurnResult, error) {
	text, errText, _, cost := r.target.orch.RunLocalBotTurn(ctx, StartBotTurnOpts{
		ThreadID: r.lane, BotID: req.BotID, RoomThreadID: req.RoomID,
		Source: "bot-room", EphemeralContext: req.EphemeralContext, UserText: req.UserText, FileParts: req.Files,
	})
	if errText != "" {
		return RemoteTurnResult{}, errTextError(errText)
	}
	return RemoteTurnResult{Text: text, CostUsd: cost}, nil
}

type errTextError string

func (e errTextError) Error() string { return string(e) }

func TestTwoOrchestratorRemoteTurnRoundTrip(t *testing.T) {
	source := newGroupFixture(t)
	target := newGroupFixture(t)
	target.set(func(h *fakeHost) {
		h.turnFn = func(opts StartBotTurnOpts, _ <-chan struct{}) (string, string) {
			if !strings.Contains(opts.UserText, "跑一下测试") {
				return "", "target did not receive the room task"
			}
			return "company PC: tests passed", ""
		}
	})
	lane, err := target.host.CreateRoomLane(target.ctx, target.room.ThreadID, target.dev.ID, "Remote lane", "")
	if err != nil {
		t.Fatal(err)
	}
	source.set(func(h *fakeHost) {
		h.turnFn = func(StartBotTurnOpts, <-chan struct{}) (string, string) { return "(no output)", "" }
	})
	room, err := source.orch.AddRemoteMember(source.ctx, source.room.ThreadID, RemoteMemberInput{
		DeviceID: "company-device", DeviceName: "company-pc",
		BotID: target.dev.ID, Slug: target.dev.Slug, Name: target.dev.Name, Description: "target machine bot",
	})
	if err != nil {
		t.Fatal(err)
	}
	var slug string
	for _, m := range room.Members {
		if m.MemberKey == "company-device:"+target.dev.ID {
			slug = m.Slug
		}
	}
	if slug == "" {
		t.Fatal("remote member slug missing")
	}
	source.orch.SetRemoteRunner(&localBridgeRunner{target: target, lane: lane})
	source.host.human("@" + slug + " 跑一下测试")
	if err := source.orch.OnUserMessage(source.ctx, source.room.ThreadID, "", "@"+slug+" 跑一下测试"); err != nil {
		t.Fatal(err)
	}
	waitForCondition(t, 3*time.Second, func() bool {
		for _, p := range source.posts() {
			if p.text == "company PC: tests passed" {
				return true
			}
		}
		return false
	})
	// The target device ran its own local bot turn with the source room's prompt.
	turns := target.turns()
	if len(turns) != 1 || turns[0].BotID != target.dev.ID || !strings.Contains(turns[0].UserText, "跑一下测试") {
		t.Fatalf("target turns = %+v", turns)
	}
	if !strings.Contains(turns[0].EphemeralContext, "<bot_room") || !strings.Contains(turns[0].EphemeralContext, "company-pc") {
		t.Fatalf("target prompt missing room/device context:\n%s", turns[0].EphemeralContext)
	}
	// The answer landed back in the source room with remote device identity.
	var remoteLine *RoomLine
	for _, l := range source.host.RoomLog(source.ctx, source.room.ThreadID, 20) {
		if l.Text == "company PC: tests passed" {
			copy := l
			remoteLine = &copy
		}
	}
	if remoteLine == nil || !remoteLine.Remote || remoteLine.DeviceName != "company-pc" || remoteLine.BotID != "company-device:"+target.dev.ID {
		t.Fatalf("source remote line = %+v", remoteLine)
	}
}
