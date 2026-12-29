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
	// A remote member's tool-approval card, forwarded to the room's host so
	// the owner can answer it in the room (on the host's phone/desktop)
	// instead of only on the member's own computer.
	KindRoomApprovalRequest = "room.approval.request"
	// The host's answer (or a dismissal) for a forwarded card, and the
	// member device's own resolution of a card it forwarded. Both carry
	// the same shape; the receiver settles its local card, first answer
	// on either side wins.
	KindRoomApprovalResult = "room.approval.result"
	// Host -> member: a snapshot of the room (title, roster, seats, recent
	// messages) so the member device can mirror the room locally and show
	// it in its own sidebar. Without it a joined room is invisible on the
	// member's desktop: it only ever existed on the host.
	KindRoomSync = "room.sync"
	// Member -> host: the owner typed in the mirrored room on the member
	// device; the host persists it as a normal room user message.
	KindRoomUserMessage = "room.user.message"
	// Host -> member: list the models on the member's own machine, so a
	// person configuring that bot picks from its real list, not the
	// host's. Member answers with KindRoomModelsResult.
	KindRoomModels       = "room.models"
	KindRoomModelsResult = "room.models.result"
	// Member -> host: store a manually picked model for one room member
	// (deviceId+botId). The roster lives on the host, so a pick made on a
	// member device (for its own bot or the host's) must land there.
	KindRoomModelSet       = "room.model.set"
	KindRoomModelSetResult = "room.model.set.result"
	// Member -> host: the turn was accepted into the member's local queue.
	// The host marks its persisted dispatch acked; the row is deleted only
	// when the turn result (the final ack) arrives.
	KindRoomTurnAck = "room.turn.ack"
	// Heartbeat probe (stage 3.4): host pings a member device, the member
	// pongs with a strictly increasing sequence and its monotonic clock.
	KindRoomPing = "room.ping"
	KindRoomPong = "room.pong"
	// Attachment hash pull (stage 3.2): ask what the peer already has,
	// then send only the missing bytes in chunks.
	KindRoomAttachmentHave       = "room.attachment.have"
	KindRoomAttachmentHaveResult = "room.attachment.have.result"
	KindRoomAttachmentChunk      = "room.attachment.chunk"
	KindRoomAttachmentChunkAck   = "room.attachment.chunk.ack"
	// Mirror -> host: this device wants to view an attachment it does not
	// hold yet; the holder answers with the usual chunk stream.
	KindRoomAttachmentPull = "room.attachment.pull"
	// Member -> host: one audit event from the member device, so the host
	// aggregates the whole room's cross-device audit trail.
	KindRoomAuditEvent = "room.audit.event"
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
	// Model is the bot's own picked model on its home device, so the
	// host roster shows what it will run before anyone re-picks.
	Model string `json:"model,omitempty"`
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
	HostDeviceID string         `json:"hostDeviceId,omitempty"`
	HostName     string         `json:"hostName,omitempty"`
	Members      []JoinedMember `json:"members,omitempty"`
}

// TurnRequest asks a remote device to run one local bot turn.
type TurnRequest struct {
	V         int    `json:"v"`
	Kind      string `json:"kind"`
	RequestID string `json:"requestId"`
	RoomID    string `json:"roomId"`
	RoomTitle string `json:"roomTitle,omitempty"`
	BotID     string `json:"botId"`
	BotSlug   string `json:"botSlug,omitempty"`
	BotName   string `json:"botName,omitempty"`
	// Model is the manually picked model for this bot in the target
	// device's own "provider:model" form. Older targets ignore it.
	Model            string `json:"model,omitempty"`
	EphemeralContext string `json:"ephemeralContext,omitempty"`
	UserText         string `json:"userText,omitempty"`
	Files            []any  `json:"files,omitempty"`
	FromDeviceID     string `json:"fromDeviceId,omitempty"`
	FromDeviceName   string `json:"fromDeviceName,omitempty"`
	// Author names who dispatched (owner/router/bot slug) for audit.
	Author     string `json:"author,omitempty"`
	LeaseTTLMs int64  `json:"leaseTtlMs,omitempty"`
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

// ModelEntry is one model on a device, as that device lists it.
type ModelEntry struct {
	Key          string `json:"key"` // provider:model, as the device knows it
	Name         string `json:"name,omitempty"`
	ProviderName string `json:"providerName,omitempty"`
}

// ModelsRequest asks a member device for its own model list.
type ModelsRequest struct {
	V         int    `json:"v"`
	Kind      string `json:"kind"`
	RequestID string `json:"requestId"`
	BotID     string `json:"botId,omitempty"`
}

// ModelsResult answers ModelsRequest with the device's real list.
type ModelsResult struct {
	V         int          `json:"v"`
	Kind      string       `json:"kind"`
	RequestID string       `json:"requestId"`
	OK        bool         `json:"ok"`
	Error     string       `json:"error,omitempty"`
	Models    []ModelEntry `json:"models,omitempty"`
}

// ModelSetRequest asks the room host to store a member's manual model.
type ModelSetRequest struct {
	V         int    `json:"v"`
	Kind      string `json:"kind"`
	RequestID string `json:"requestId"`
	RoomID    string `json:"roomId"`
	DeviceID  string `json:"deviceId"`
	BotID     string `json:"botId"`
	Model     string `json:"model,omitempty"`
}

// ModelSetResult answers ModelSetRequest.
type ModelSetResult struct {
	V         int    `json:"v"`
	Kind      string `json:"kind"`
	RequestID string `json:"requestId"`
	OK        bool   `json:"ok"`
	Error     string `json:"error,omitempty"`
}

// RouterMessage lets a room router (小卡皮) post with its own identity.
type RouterMessage struct {
	V         int    `json:"v"`
	Kind      string `json:"kind"`
	RequestID string `json:"requestId,omitempty"`
	RoomID    string `json:"roomId"`
	Text      string `json:"text"`
}

// ApprovalRequest forwards one pending tool-approval card from the
// member's computer to the room host. Request is the card exactly as the
// member's approval dispatcher raised it (requestId, source, title,
// message, labels, metadata); its threadId names the member's hidden
// lane ("remote:<roomId>") and the host rewrites it to the room itself.
type ApprovalRequest struct {
	V         int             `json:"v"`
	Kind      string          `json:"kind"`
	RequestID string          `json:"requestId"` // the card's own requestId
	RoomID    string          `json:"roomId"`
	BotID     string          `json:"botId,omitempty"`
	BotName   string          `json:"botName,omitempty"`
	TimeoutMs int64           `json:"timeoutMs,omitempty"`
	Request   json.RawMessage `json:"request"`
}

// ApprovalResult settles a forwarded card on the receiving side.
type ApprovalResult struct {
	V          int     `json:"v"`
	Kind       string  `json:"kind"`
	RequestID  string  `json:"requestId"`
	RoomID     string  `json:"roomId,omitempty"`
	Approved   bool    `json:"approved"`
	Action     string  `json:"action"` // allow_once | allow_always | deny | deny_with_reason
	Reason     string  `json:"reason,omitempty"`
	DenyReason *string `json:"denyReason,omitempty"`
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

// SyncMember is one roster entry in a room snapshot, local or remote.
type SyncMember struct {
	BotID      string  `json:"botId"`
	Slug       string  `json:"slug"`
	Name       string  `json:"name"`
	Avatar     *string `json:"avatar,omitempty"`
	Color      string  `json:"color,omitempty"`
	Role       string  `json:"role,omitempty"`
	Enabled    bool    `json:"enabled"`
	MemberKey  string  `json:"memberKey,omitempty"`
	DeviceID   string  `json:"deviceId,omitempty"`
	DeviceName string  `json:"deviceName,omitempty"`
	Remote     bool    `json:"remote,omitempty"`
	Online     *bool   `json:"online,omitempty"`
	Model      string  `json:"model,omitempty"`
	// PresenceState is online | suspect | offline | unknown (heartbeat).
	PresenceState string `json:"presenceState,omitempty"`
	// QueuedCount is persisted dispatches waiting for this member.
	QueuedCount int `json:"queuedCount,omitempty"`
}

// SyncParticipant is a non-bot seat (owner / router) in a snapshot.
type SyncParticipant struct {
	Kind   string `json:"kind"`
	Name   string `json:"name"`
	Online bool   `json:"online"`
}

// SyncMessage is one mirrored chat_messages row, verbatim.
type SyncMessage struct {
	ID        string `json:"id"`
	ParentID  string `json:"parentId,omitempty"`
	SlotID    string `json:"slotId,omitempty"`
	Depth     int    `json:"depth,omitempty"`
	Message   string `json:"message"`
	Metadata  string `json:"metadata,omitempty"`
	Timestamp string `json:"timestamp,omitempty"`
}

// RoomSync is the host's snapshot of a room for its remote members.
type RoomSync struct {
	V            int               `json:"v"`
	Kind         string            `json:"kind"`
	RoomID       string            `json:"roomId"`
	Title        string            `json:"title"`
	Description  string            `json:"description,omitempty"`
	HostDeviceID string            `json:"hostDeviceId,omitempty"`
	HostName     string            `json:"hostName,omitempty"`
	Members      []SyncMember      `json:"members,omitempty"`
	Participants []SyncParticipant `json:"participants,omitempty"`
	ActivePath   []string          `json:"activePath,omitempty"`
	Messages     []SyncMessage     `json:"messages,omitempty"`
	UpdatedAt    string            `json:"updatedAt,omitempty"`
}

// UserMessage is an owner message typed on a member device's mirror.
type UserMessage struct {
	V        int    `json:"v"`
	Kind     string `json:"kind"`
	RoomID   string `json:"roomId"`
	Text     string `json:"text"`
	ClientID string `json:"clientId,omitempty"` // member-side message id, for dedupe
}

// TurnAck tells the host a dispatched turn entered the member's queue.
type TurnAck struct {
	V         int    `json:"v"`
	Kind      string `json:"kind"`
	RequestID string `json:"requestId"`
	RoomID    string `json:"roomId,omitempty"`
}

// Ping is a heartbeat probe. Seq increases strictly per sender; MonoMs is
// the sender's monotonic clock (ms since its process start), so wall-clock
// jumps cannot fake freshness.
type Ping struct {
	V      int    `json:"v"`
	Kind   string `json:"kind"`
	Seq    uint64 `json:"seq"`
	MonoMs int64  `json:"monoMs"`
	RoomID string `json:"roomId,omitempty"`
}

// Pong answers Ping, echoing its Seq and carrying the responder's own
// monotonic clock plus the stage-3 capabilities it supports, so the host
// only relies on heartbeat/attachment/audit behavior the peer really has.
type Pong struct {
	V      int      `json:"v"`
	Kind   string   `json:"kind"`
	Seq    uint64   `json:"seq"`
	MonoMs int64    `json:"monoMs"`
	Caps   []string `json:"caps,omitempty"`
}

// Stage-3 capability names advertised in Pong.Caps.
const (
	CapTurnAck        = "turn-ack"
	CapHeartbeat      = "heartbeat"
	CapAttachmentHash = "attachment-hash"
	CapAudit          = "audit"
)

// AttachmentRef identifies one attachment by content hash.
type AttachmentRef struct {
	Sha256    string `json:"sha256"`
	Size      int64  `json:"size"`
	MediaType string `json:"mediaType,omitempty"`
	Filename  string `json:"filename,omitempty"`
}

// AttachmentHave asks which of these hashes the peer already stores (and
// how many bytes of a partial transfer it holds, for resume).
type AttachmentHave struct {
	V         int             `json:"v"`
	Kind      string          `json:"kind"`
	RequestID string          `json:"requestId"`
	Refs      []AttachmentRef `json:"refs"`
}

// AttachmentHaveResult answers AttachmentHave.
type AttachmentHaveResult struct {
	V         int              `json:"v"`
	Kind      string           `json:"kind"`
	RequestID string           `json:"requestId"`
	Have      map[string]int64 `json:"have"` // sha256 -> bytes held (size = complete)
}

// AttachmentChunk carries one slice of an attachment's bytes.
type AttachmentChunk struct {
	V         int    `json:"v"`
	Kind      string `json:"kind"`
	RequestID string `json:"requestId"`
	Sha256    string `json:"sha256"`
	Offset    int64  `json:"offset"`
	Total     int64  `json:"total"`
	MediaType string `json:"mediaType,omitempty"`
	Filename  string `json:"filename,omitempty"`
	DataB64   string `json:"dataB64"`
}

// AttachmentChunkAck reports the peer's verified state after a chunk:
// complete only when the full bytes hash to Sha256.
type AttachmentChunkAck struct {
	V         int    `json:"v"`
	Kind      string `json:"kind"`
	RequestID string `json:"requestId"`
	Sha256    string `json:"sha256"`
	HaveBytes int64  `json:"haveBytes"`
	Complete  bool   `json:"complete"`
	Error     string `json:"error,omitempty"`
}

// AttachmentPull asks the holder of Sha256 to stream it to the asker
// (viewing an attachment on a mirror device that never received the
// turn). HaveBytes is the asker's partial length, for resume.
type AttachmentPull struct {
	V         int    `json:"v"`
	Kind      string `json:"kind"`
	RoomID    string `json:"roomId,omitempty"`
	Sha256    string `json:"sha256"`
	HaveBytes int64  `json:"haveBytes,omitempty"`
}

// AuditEvent is one cross-device audit record forwarded to the host. The
// host stamps DeviceID from the relay-authenticated sender, never from
// this payload.
type AuditEvent struct {
	V      int    `json:"v"`
	Kind   string `json:"kind"`
	RoomID string `json:"roomId"`
	BotID  string `json:"botId,omitempty"`
	Author string `json:"author,omitempty"`
	Model  string `json:"model,omitempty"`
	Event  string `json:"event"`
	Detail string `json:"detail,omitempty"`
	At     string `json:"at,omitempty"`
}
