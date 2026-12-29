package server

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"net/http"
	"strings"
	"time"

	"github.com/yetone/alma/server-go/internal/bots"
	"github.com/yetone/alma/server-go/internal/dbrow"
	"github.com/yetone/alma/server-go/internal/httpx"
	"github.com/yetone/alma/server-go/internal/jsonx"
	"github.com/yetone/alma/server-go/internal/msgtree"
	"github.com/yetone/alma/server-go/internal/router"
)

// registerRoomMessageRoutes adds the API-layer phone/room send entry point.
// The WebSocket path stays handleBotRoomSend; both hand floor scheduling to
// Bots.OnUserMessage.
func (s *Server) registerRoomMessageRoutes(r *router.Registry) {
	r.Handle(http.MethodPost, "/api/rooms/:threadId/messages", bots.Group, true, func(w http.ResponseWriter, req *http.Request, body []byte, _ bool) error {
		var in struct {
			Text string `json:"text"`
		}
		if err := json.Unmarshal(body, &in); err != nil || strings.TrimSpace(in.Text) == "" {
			return remoteWriteErr(w, req, 400, "text is required")
		}
		id, err := s.sendRoomUserMessage(req.Context(), router.Param(req, "threadId"), strings.TrimSpace(in.Text))
		if err != nil {
			status := 400
			if strings.Contains(err.Error(), "not found") {
				status = 404
			}
			return remoteWriteErr(w, req, status, err.Error())
		}
		httpx.JSON(w, req, http.StatusOK, map[string]any{"ok": true, "messageId": id})
		return nil
	})
}

// sendRoomUserMessage persists a human room message and wakes the room's
// bots asynchronously, mirroring handleBotRoomSend for API clients.
func (s *Server) sendRoomUserMessage(ctx context.Context, roomID, text string) (string, error) {
	return s.sendRoomUserMessageID(ctx, roomID, text, "")
}

// sendRoomUserMessageID is sendRoomUserMessage with a caller-chosen
// message id (a mirror device forwarding its optimistic id, so the sync
// snapshot dedupes instead of doubling the message).
func (s *Server) sendRoomUserMessageID(ctx context.Context, roomID, text, clientID string) (string, error) {
	if s.Remote != nil && s.Remote.forwardRoomUserMessage(ctx, roomID, text, clientID) {
		return roomID + "--" + clientID, nil
	}
	if s.DB() == nil {
		s.openDB()
	}
	if s.Bots == nil {
		return "", errors.New("bots unavailable")
	}
	if !s.Bots.IsRoom(ctx, roomID) {
		return "", errors.New("Bot room not found")
	}
	db := s.DB()
	if db == nil {
		return "", errors.New("database unavailable")
	}
	uiID := clientID
	if uiID == "" {
		uiID = dbrow.NewID()
	}
	rowID := roomID + "--" + uiID
	part := jsonx.NewObject()
	part.Set("type", "text")
	part.Set("text", text)
	msg := jsonx.NewObject()
	msg.Set("id", uiID)
	msg.Set("role", "user")
	msg.Set("parts", []any{part})
	err := msgtree.Insert(ctx, db, msgtree.Request{
		ThreadID: roomID,
		Row: msgtree.Row{
			ID: rowID, Message: jsonx.MarshalString(msg), Metadata: "{}", SlotID: rowID,
		},
		AppendToActivePath: true, ParentFromPath: true, KeepDepth: true,
		Role: "user", UserParticipation: true,
	})
	if err != nil {
		return "", err
	}
	if s.Threads != nil && s.botThreads != nil {
		if row := s.botThreads.TurnAssistantForBroadcast(ctx, rowID); row != nil {
			_ = s.Threads.Broadcast(ctx, "message_added", json.RawMessage(jsonx.Marshal(row)), nil)
		}
	}
	go func() {
		bg, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		if err := s.Bots.OnUserMessage(bg, roomID, rowID, text); err != nil {
			log.Printf("[Bots] room %s: OnUserMessage: %v", roomID, err)
		}
	}()
	if s.Remote != nil {
		s.Remote.pushRoomSyncSoon(roomID)
	}
	return rowID, nil
}
