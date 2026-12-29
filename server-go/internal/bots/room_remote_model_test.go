package bots

import (
	"strings"
	"testing"
	"time"
)

// T-421: a manually picked model for a remote bot is stored on the
// roster, survives a re-join, and travels with the dispatched turn.
func TestRemoteMemberManualModelDispatches(t *testing.T) {
	g := newGroupFixture(t)
	g.set(func(h *fakeHost) {
		h.turnFn = func(StartBotTurnOpts, <-chan struct{}) (string, string) { return "(no output)", "" }
	})
	room, err := g.orch.AddRemoteMember(g.ctx, g.room.ThreadID, RemoteMemberInput{
		DeviceID: "device-company", DeviceName: "company-pc",
		BotID: "remote-dev", Slug: "company", Name: "Company Helper",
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
	room, err = g.orch.SetRemoteMemberModel(g.ctx, g.room.ThreadID, "device-company", "remote-dev", "cctq:gpt-6.2-sol")
	if err != nil {
		t.Fatal(err)
	}
	for _, m := range room.Members {
		if m.MemberKey == "device-company:remote-dev" && m.Model != "cctq:gpt-6.2-sol" {
			t.Fatalf("roster model = %q", m.Model)
		}
	}
	// A re-join with no model reported must not wipe the manual pick.
	room, err = g.orch.AddRemoteMember(g.ctx, g.room.ThreadID, RemoteMemberInput{
		DeviceID: "device-company", DeviceName: "company-pc",
		BotID: "remote-dev", Slug: "company", Name: "Company Helper",
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, m := range room.Members {
		if m.MemberKey == "device-company:remote-dev" && m.Model != "cctq:gpt-6.2-sol" {
			t.Fatalf("re-join wiped model: %q", m.Model)
		}
	}

	runner := &fakeRemoteRunner{fn: func(req RemoteTurnRequest) (RemoteTurnResult, error) {
		return RemoteTurnResult{Text: "gpt answer", Model: "cctq:gpt-6.2-sol"}, nil
	}}
	g.orch.SetRemoteRunner(runner)
	g.host.human("@" + slug + " 你好")
	if err := g.orch.OnUserMessage(g.ctx, g.room.ThreadID, "", "@"+slug+" 你好"); err != nil {
		t.Fatal(err)
	}
	waitForCondition(t, 3*time.Second, func() bool {
		for _, p := range g.posts() {
			if p.text == "gpt answer" {
				return true
			}
		}
		return false
	})
	reqs := runner.requests()
	if len(reqs) != 1 || reqs[0].Model != "cctq:gpt-6.2-sol" {
		t.Fatalf("dispatched requests = %+v, want model cctq:gpt-6.2-sol", reqs)
	}
}

// T-421: quota exhaustion is not "device offline".
func TestRemoteFailureNoticeClassification(t *testing.T) {
	cases := []struct{ err, want string }{
		{"Volcengine Ark: You have exceeded the 5-hour usage quota. It will reset at 2026-12-29 14:30:02", "模型额度用完"},
		{"offline: relay peererr", "所在设备离线"},
		{"model cctq:nope is not available on this device", "不存在"},
		{"boom", "派单失败"},
	}
	for _, c := range cases {
		got := remoteFailureNotice("公司助手", c.err)
		if !strings.Contains(got, c.want) {
			t.Fatalf("notice(%q) = %q, want contains %q", c.err, got, c.want)
		}
		if strings.Contains(c.err, "quota") && strings.Contains(got, "离线") {
			t.Fatalf("quota notice still says offline: %q", got)
		}
	}
}
