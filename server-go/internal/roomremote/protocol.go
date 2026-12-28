package roomremote

import (
	"encoding/json"
	"errors"
	"fmt"
)

// ProtocolVersion is the payload version inside relay peer frames.
const ProtocolVersion = 1

// Relay peer payloads are capped at 256 KiB by the relay.
const MaxPeerPayload = 256 * 1024

// Peer message kinds carried inside a relay peer frame's JSON string (`s`).
const (
	KindRoomJoin       = "room.join"
	KindRoomJoinResult = "room.join.result"
	KindRoomTurn       = "room.turn"
	KindRoomTurnResult = "room.turn.result"
	KindRoomMessage    = "room.message"
)

var ErrPeerPayloadTooLarge = errors.New("peer payload too large")

// Envelope is the common prefix of every peer payload.
type Envelope struct {
	V         int    `json:"v"`
	Kind      string `json:"kind"`
	RequestID string `json:"requestId,omitempty"`
}

// RemoteBot is a bot roster entry a joining device exposes.
type RemoteBot struct {
	BotID       string  `json:"botId"`
	Slug        string  `json:"slug"`
	Name        string  `json:"name"`
	Avatar      *string `json:"avatar,omitempty"`
	Color       string  `json:"color,omitempty"`
	Description string  `json:"description,omitempty"`
	Enabled     bool    `json:"enabled"`
}

// JoinRequest asks the host of a room to admit the sender's bots.
type JoinRequest struct {
	V          int         `json:"v"`
	Kind       string      `json:"kind"`
	RequestID  string      `json:"requestId"`
	Code       string      `json:"code"`
	RoomID     string      `json:"roomId,omitempty"`
	DeviceName string      `json:"deviceName,omitempty"`
	Bots       []RemoteBot `json:"bots"`
}

// JoinedMember describes one remote member the host admitted.
type JoinedMember struct {
	DeviceID   string `json:"deviceId"`
	DeviceName string `json:"deviceName,omitempty"`
	BotID      string `json:"botId"`
	MemberKey  string `json:"memberKey"`
	Slug       string `json:"slug"`
	Name       string `json:"name"`
}

// JoinResult answers JoinRequest.
type JoinResult struct {
	V            int            `json:"v"`
	Kind         string         `json:"kind"`
	RequestID    string         `json:"requestId"`
	OK           bool           `json:"ok"`
	Error        string         `json:"error,omitempty"`
	RoomThreadID string         `json:"roomThreadId,omitempty"`
	RoomTitle    string         `json:"roomTitle,omitempty"`
	Members      []JoinedMember `json:"members,omitempty"`
}

// TurnRequest asks a remote device to run one local bot turn.
type TurnRequest struct {
	V                int    `json:"v"`
	Kind             string `json:"kind"`
	RequestID        string `json:"requestId"`
	RoomID           string `json:"roomId"`
	RoomTitle        string `json:"roomTitle,omitempty"`
	BotID            string `json:"botId"`
	BotSlug          string `json:"botSlug,omitempty"`
	BotName          string `json:"botName,omitempty"`
	EphemeralContext string `json:"ephemeralContext,omitempty"`
	UserText         string `json:"userText,omitempty"`
	Files            []any  `json:"files,omitempty"`
	FromDeviceID     string `json:"fromDeviceId,omitempty"`
	FromDeviceName   string `json:"fromDeviceName,omitempty"`
	LeaseTTLMs       int64  `json:"leaseTtlMs,omitempty"`
	// FoldedCount is set by the target when busy requests were folded into
	// this single execution.
	FoldedCount int `json:"foldedCount,omitempty"`
}

// TurnResult is the remote bot's answer.
type TurnResult struct {
	V         int     `json:"v"`
	Kind      string  `json:"kind"`
	RequestID string  `json:"requestId"`
	OK        bool    `json:"ok"`
	Text      string  `json:"text,omitempty"`
	Error     string  `json:"error,omitempty"`
	Model     string  `json:"model,omitempty"`
	CostUsd   float64 `json:"costUsd,omitempty"`
}

// RouterMessage lets a room router (小卡皮) post with its own identity.
type RouterMessage struct {
	V         int    `json:"v"`
	Kind      string `json:"kind"`
	RequestID string `json:"requestId,omitempty"`
	RoomID    string `json:"roomId"`
	Text      string `json:"text"`
}

// EncodePeer marshals a peer payload and enforces the relay's 256 KiB cap.
func EncodePeer(v any) ([]byte, error) {
	b, err := json.Marshal(v)
	if err != nil {
		return nil, err
	}
	if len(b) > MaxPeerPayload {
		return nil, fmt.Errorf("%w: %d bytes (max %d)", ErrPeerPayloadTooLarge, len(b), MaxPeerPayload)
	}
	return b, nil
}

// DecodePeer parses a peer payload.
func DecodePeer(data []byte, v any) error {
	if len(data) == 0 {
		return errors.New("empty peer payload")
	}
	if len(data) > MaxPeerPayload {
		return ErrPeerPayloadTooLarge
	}
	return json.Unmarshal(data, v)
}

// DecodeEnvelope returns the common envelope without consuming the payload.
func DecodeEnvelope(data []byte) (Envelope, error) {
	var e Envelope
	if err := DecodePeer(data, &e); err != nil {
		return e, err
	}
	if e.Kind == "" {
		return e, errors.New("peer payload missing kind")
	}
	return e, nil
}
