package server

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"time"

	"github.com/yetone/alma/server-go/internal/bots"
	"github.com/yetone/alma/server-go/internal/httpx"
	"github.com/yetone/alma/server-go/internal/mobilerelay"
	"github.com/yetone/alma/server-go/internal/roomremote"
	"github.com/yetone/alma/server-go/internal/router"
)

func remoteWriteErr(w http.ResponseWriter, r *http.Request, status int, msg string) error {
	httpx.JSON(w, r, status, map[string]any{"error": msg})
	return nil
}

// registerRoomRemoteRoutes mounts the stage-2 room remote APIs. They live
// beside /api/rooms* so a phone or another device uses the same room model.
func (s *Server) registerRoomRemoteRoutes(r *router.Registry) {
	if s.Remote == nil {
		return
	}
	group := bots.Group
	r.Handle(http.MethodPost, "/api/rooms/remote-connections/join", group, true, func(w http.ResponseWriter, req *http.Request, body []byte, _ bool) error {
		var in struct {
			Connection string `json:"connection"`
		}
		if err := json.Unmarshal(body, &in); err != nil || strings.TrimSpace(in.Connection) == "" {
			return remoteWriteErr(w, req, 400, "connection is required")
		}
		res, err := s.Remote.JoinConnection(req.Context(), in.Connection)
		if err != nil {
			status := 400
			if errors.Is(err, mobilerelay.ErrPeerOffline) {
				status = 502
			}
			if res != nil && res.RequestID != "" {
				httpx.JSON(w, req, status, map[string]any{"ok": false, "error": err.Error(), "requestId": res.RequestID})
				return nil
			}
			return remoteWriteErr(w, req, status, err.Error())
		}
		httpx.JSON(w, req, http.StatusOK, res)
		return nil
	})
	r.Handle(http.MethodPost, "/api/rooms/:threadId/remote-connections", group, true, func(w http.ResponseWriter, req *http.Request, body []byte, _ bool) error {
		roomID := router.Param(req, "threadId")
		if !s.Bots.IsRoom(req.Context(), roomID) {
			return remoteWriteErr(w, req, 404, "Bot room not found")
		}
		var in struct {
			Label      string `json:"label"`
			TTLSeconds int    `json:"ttlSeconds"`
		}
		_ = json.Unmarshal(body, &in)
		ttl := time.Duration(in.TTLSeconds) * time.Second
		if ttl <= 0 {
			ttl = 24 * time.Hour
		}
		if ttl > 30*24*time.Hour {
			return remoteWriteErr(w, req, 400, "ttlSeconds is too large")
		}
		created, err := s.Remote.CreateConnection(req.Context(), roomID, in.Label, ttl)
		if err != nil {
			if strings.Contains(err.Error(), "not configured") {
				return remoteWriteErr(w, req, 503, err.Error())
			}
			return remoteWriteErr(w, req, 400, err.Error())
		}
		httpx.JSON(w, req, http.StatusOK, created)
		return nil
	})
	r.Handle(http.MethodGet, "/api/rooms/:threadId/remote-connections", group, false, func(w http.ResponseWriter, req *http.Request, _ []byte, _ bool) error {
		roomID := router.Param(req, "threadId")
		if !s.Bots.IsRoom(req.Context(), roomID) {
			return remoteWriteErr(w, req, 404, "Bot room not found")
		}
		list, err := s.Remote.ListConnections(req.Context(), roomID)
		if err != nil {
			return remoteWriteErr(w, req, 500, err.Error())
		}
		httpx.JSON(w, req, http.StatusOK, map[string]any{"connections": list})
		return nil
	})
	r.Handle(http.MethodPost, "/api/rooms/:threadId/remote-connections/:id/revoke", group, true, func(w http.ResponseWriter, req *http.Request, _ []byte, _ bool) error {
		roomID := router.Param(req, "threadId")
		id := router.Param(req, "id")
		conn, err := s.Remote.RevokeConnection(req.Context(), roomID, id)
		if err != nil {
			if errors.Is(err, roomremote.ErrConnectionNotFound) {
				return remoteWriteErr(w, req, 404, err.Error())
			}
			return remoteWriteErr(w, req, 400, err.Error())
		}
		httpx.JSON(w, req, http.StatusOK, map[string]any{"connection": conn})
		return nil
	})
	r.Handle(http.MethodPost, "/api/rooms/:threadId/remote-members", group, true, func(w http.ResponseWriter, req *http.Request, body []byte, _ bool) error {
		var in bots.RemoteMemberInput
		if err := json.Unmarshal(body, &in); err != nil {
			return remoteWriteErr(w, req, 400, "invalid body")
		}
		if in.DeviceName == "" && in.DeviceID != "" {
			in.DeviceName = s.Remote.deviceNameFor(req.Context(), in.DeviceID)
		}
		room, err := s.Bots.AddRemoteMember(req.Context(), router.Param(req, "threadId"), in)
		if err != nil {
			return remoteWriteErr(w, req, 400, err.Error())
		}
		httpx.JSON(w, req, http.StatusOK, room)
		return nil
	})
	r.Handle(http.MethodDelete, "/api/rooms/:threadId/remote-members/:deviceId/:botId", group, false, func(w http.ResponseWriter, req *http.Request, _ []byte, _ bool) error {
		room, err := s.Bots.RemoveRemoteMember(req.Context(), router.Param(req, "threadId"), router.Param(req, "deviceId"), router.Param(req, "botId"))
		if err != nil {
			return remoteWriteErr(w, req, 404, err.Error())
		}
		httpx.JSON(w, req, http.StatusOK, room)
		return nil
	})
	// Configuring a remote bot's model: the list comes from that bot's
	// own machine over the peer channel, and the pick is stored on the
	// room roster so the next dispatched turn carries it.
	r.Handle(http.MethodGet, "/api/rooms/:threadId/remote-members/:deviceId/:botId/models", group, false, func(w http.ResponseWriter, req *http.Request, _ []byte, _ bool) error {
		if !s.Bots.IsRoom(req.Context(), router.Param(req, "threadId")) {
			return remoteWriteErr(w, req, 404, "Bot room not found")
		}
		models, err := s.Remote.fetchRemoteModels(req.Context(), router.Param(req, "deviceId"), router.Param(req, "botId"))
		if err != nil {
			status := 502
			if errors.Is(err, mobilerelay.ErrPeerOffline) {
				status = 502
			}
			return remoteWriteErr(w, req, status, err.Error())
		}
		httpx.JSON(w, req, http.StatusOK, map[string]any{"models": models})
		return nil
	})
	r.Handle(http.MethodPut, "/api/rooms/:threadId/remote-members/:deviceId/:botId/model", group, true, func(w http.ResponseWriter, req *http.Request, body []byte, _ bool) error {
		var in struct {
			Model string `json:"model"`
		}
		if err := json.Unmarshal(body, &in); err != nil {
			return remoteWriteErr(w, req, 400, "invalid body")
		}
		room, err := s.Remote.setMemberModel(req.Context(), router.Param(req, "threadId"), router.Param(req, "deviceId"), router.Param(req, "botId"), in.Model)
		if err != nil {
			return remoteWriteErr(w, req, 404, err.Error())
		}
		httpx.JSON(w, req, http.StatusOK, room)
		return nil
	})
	r.Handle(http.MethodPost, "/api/rooms/:threadId/router-post", group, true, func(w http.ResponseWriter, req *http.Request, body []byte, _ bool) error {
		var in struct {
			Text string `json:"text"`
		}
		_ = json.Unmarshal(body, &in)
		id, err := s.Bots.OnRouterMessage(req.Context(), router.Param(req, "threadId"), in.Text)
		if err != nil {
			return remoteWriteErr(w, req, 400, err.Error())
		}
		s.Remote.pushRoomSyncSoon(router.Param(req, "threadId"))
		httpx.JSON(w, req, http.StatusOK, map[string]any{"ok": true, "messageId": id})
		return nil
	})
	r.Handle(http.MethodPost, "/api/rooms/:threadId/remote-sync", group, true, func(w http.ResponseWriter, req *http.Request, _ []byte, _ bool) error {
		roomID := router.Param(req, "threadId")
		if !s.Bots.IsRoom(req.Context(), roomID) {
			return remoteWriteErr(w, req, 404, "Bot room not found")
		}
		go s.Remote.pushRoomSync(context.Background(), roomID)
		httpx.JSON(w, req, http.StatusOK, map[string]any{"ok": true})
		return nil
	})
	r.Handle(http.MethodGet, "/api/remote/identity", group, false, func(w http.ResponseWriter, req *http.Request, _ []byte, _ bool) error {
		httpx.JSON(w, req, http.StatusOK, s.Remote.identity())
		return nil
	})
	r.Handle(http.MethodGet, "/api/remote/presence", group, false, func(w http.ResponseWriter, req *http.Request, _ []byte, _ bool) error {
		agents, err := s.Remote.refreshPresence(req.Context())
		if err != nil {
			return remoteWriteErr(w, req, 502, err.Error())
		}
		httpx.JSON(w, req, http.StatusOK, map[string]any{"agents": agents, "self": s.Remote.identity()})
		return nil
	})
}
