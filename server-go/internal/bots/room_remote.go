package bots

import (
	"context"
	"errors"
	"strings"
	"time"
)

// RemoteMemberKey is the room member identity for a bot on another device:
// deviceId+botId, so two machines with a bot called "developer" stay distinct.
func RemoteMemberKey(deviceID, botID string) string {
	return strings.TrimSpace(deviceID) + ":" + strings.TrimSpace(botID)
}

// RemoteTurnRequest is one room turn forwarded to a member's own computer.
type RemoteTurnRequest struct {
	RequestID        string
	RoomID           string
	RoomTitle        string
	BotID            string
	BotSlug          string
	BotName          string
	EphemeralContext string
	UserText         string
	Files            []any
	DeviceID         string
	// Model is the manually picked model for this bot, in the target
	// device's own "provider:model" form. Empty = target decides.
	Model string
}

// RemoteTurnResult is what the remote computer's bot answered.
type RemoteTurnResult struct {
	Text    string
	Error   string
	Model   string
	CostUsd float64
}

// RemoteTurnRunner sends a room turn to a remote device and waits for its
// result. An offline device must return an error immediately, never a fake
// success.
type RemoteTurnRunner interface {
	RunRemoteBotTurn(ctx context.Context, deviceID string, req RemoteTurnRequest) (RemoteTurnResult, error)
}

// SetRemoteRunner wires the peer transport that runs turns on other devices.
func (o *Orchestrator) SetRemoteRunner(r RemoteTurnRunner) {
	o.remoteMu.Lock()
	o.remoteRunner = r
	o.remoteMu.Unlock()
}

func (o *Orchestrator) getRemoteRunner() RemoteTurnRunner {
	o.remoteMu.Lock()
	defer o.remoteMu.Unlock()
	return o.remoteRunner
}

// SetRemotePresence wires the cached relay presence lookup used to mark
// remote members online/offline in room responses.
func (o *Orchestrator) SetRemotePresence(fn func(deviceID string) (online bool, deviceName string, known bool)) {
	o.remoteMu.Lock()
	o.remotePresence = fn
	o.remoteMu.Unlock()
}

// RemoteMemberInput adds or updates a bot on another device in a room.
type RemoteMemberInput struct {
	DeviceID    string  `json:"deviceId"`
	DeviceName  string  `json:"deviceName,omitempty"`
	BotID       string  `json:"botId"`
	Slug        string  `json:"slug,omitempty"`
	Name        string  `json:"name,omitempty"`
	Avatar      *string `json:"avatar,omitempty"`
	Color       string  `json:"color,omitempty"`
	Description string  `json:"description,omitempty"`
	Role        string  `json:"role,omitempty"`
	Enabled     *bool   `json:"enabled,omitempty"`
	// Model is the manually picked model in the member device's own
	// "provider:model" form. Nil preserves any existing pick (a re-join
	// must not wipe it); a pointer to "" clears it.
	Model *string `json:"model,omitempty"`
}

// authorForBot builds message author metadata. Remote bots keep their raw
// bot ID plus the composite member key that room lines use for identity.
func authorForBot(bot *BotProfile, model string) BotAuthorMeta {
	if bot != nil && bot.Remote {
		id := bot.RemoteBotID
		if id == "" {
			id = bot.ID
		}
		return BotAuthorMeta{
			BotID: id, MemberKey: bot.ID, DeviceID: bot.DeviceID, DeviceName: bot.DeviceName,
			Remote: true, Slug: bot.Slug, Name: bot.Name, Avatar: bot.Avatar, Color: bot.Color, Model: model,
		}
	}
	if bot == nil {
		return BotAuthorMeta{BotID: DefaultBotID, Slug: DefaultBotID, Name: "Alma", Color: defaultBotColor, Model: model}
	}
	// No MemberKey: the host-local lane identity stays the bot id;
	// device fields carry the origin proof for viewers.
	return BotAuthorMeta{
		BotID:    bot.ID,
		DeviceID: bot.DeviceID, DeviceName: bot.DeviceName,
		Slug: bot.Slug, Name: bot.Name, Avatar: bot.Avatar, Color: bot.Color, Model: model,
	}
}

// OnRouterMessage posts a message from 小卡皮 (the cloud router) with its own
// identity. It never counts as the owner: no owner loop reset, no owner
// directive in prompts. It wakes members the router names, or the room's
// normal routing when it names none.
func (o *Orchestrator) OnRouterMessage(ctx context.Context, roomThreadID, text string) (string, error) {
	host := o.getHost()
	if host == nil {
		return "", berr(503, "Room orchestrator is not ready")
	}
	room, err := o.GetRoom(ctx, roomThreadID)
	if err != nil {
		return "", err
	}
	if room == nil {
		return "", berr(404, "Bot room not found")
	}
	clean := strings.TrimSpace(text)
	if clean == "" {
		return "", berr(400, "Message text is required")
	}
	msgID := host.PostRoomMessage(ctx, roomThreadID, clean, nil, map[string]any{"senderKind": "router"}, "room-router")
	if msgID == "" {
		return "", errors.New("failed to post router message")
	}
	members := o.memberProfiles(ctx, room)
	msg := RoomLine{ID: msgID, Kind: "router", Text: clean}
	only := o.routeRoomMessage(ctx, host, room, members, clean, msg)
	o.wakeRoomBots(ctx, room, "", only)
	o.emitRoomChanged(ctx, roomThreadID)
	return msgID, nil
}

// recordRemoteSpend adds a remote turn's cost to the room budget.
func (o *Orchestrator) roomMemberProfile(ctx context.Context, roomID, memberKey string) *BotProfile {
	room, err := o.GetRoom(ctx, roomID)
	if err != nil || room == nil {
		return nil
	}
	for _, m := range room.Members {
		if !m.Enabled || memberKeyFor(m) != memberKey {
			continue
		}
		if m.Remote {
			p := remoteBotProfile(m)
			return &p
		}
		if b, _ := o.Registry.GetBot(ctx, m.BotID); b != nil && b.Enabled {
			return b
		}
	}
	return nil
}

func (o *Orchestrator) recordRemoteSpend(ctx context.Context, roomID string, cost float64) {
	if cost > 0 {
		o.recordRoomSpend(ctx, roomID, cost)
	}
}

// remoteTurnTimeout is how long the source room waits for a remote device's
// answer after the relay acked delivery. Tests shorten it.
var remoteTurnTimeout = 15 * time.Minute

// SetLocalDevice wires this computer's own device identity, shown as the
// device label on local members.
func (o *Orchestrator) SetLocalDevice(fn func() (deviceID, deviceName string)) {
	o.remoteMu.Lock()
	defer o.remoteMu.Unlock()
	o.localDevice = fn
}
