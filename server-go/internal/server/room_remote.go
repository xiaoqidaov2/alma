package server

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"log"
	"strings"
	"sync"
	"time"

	"github.com/yetone/alma/server-go/internal/bots"
	"github.com/yetone/alma/server-go/internal/mobilerelay"
	"github.com/yetone/alma/server-go/internal/roomremote"
)

// roomPeer is the subset of *mobilerelay.Client used for remote rooms. Tests
// substitute a fake to prove offline/ack behavior without a real relay.
type roomPeer interface {
	SendPeer(ctx context.Context, to, id, payload string) error
	DeviceID() string
	DeviceLabel() string
	ServerURL() string
	Presence(ctx context.Context) ([]mobilerelay.PresenceAgent, error)
}

type roomRemoteService struct {
	s     *Server
	store *roomremote.Store
	queue *roomremote.TurnQueue

	peerMu   sync.Mutex
	peerFunc func() roomPeer

	pendingMu    sync.Mutex
	turnWait     map[string]chan roomremote.TurnResult
	joinWait     map[string]chan roomremote.JoinResult
	modelsWait   map[string]chan roomremote.ModelsResult
	modelSetWait map[string]chan roomremote.ModelSetResult

	dispatchWake chan struct{}

	presenceMu sync.RWMutex
	presence   map[string]presenceEntry

	attachMu        sync.Mutex
	attachHaveWait  map[string]chan roomremote.AttachmentHaveResult
	attachChunkWait map[string]chan roomremote.AttachmentChunkAck

	heartbeatMu sync.Mutex
	heartbeats  map[string]*heartbeatEntry
	pongWait    map[string]chan roomremote.Pong
	pingSeq     uint64

	approvalMu         sync.Mutex
	activeTurns        map[string]*activeTurnRoute
	forwardedApprovals map[string]approvalRoute
	injectedApprovals  map[string]injectedApproval
}

func newRoomRemoteService(s *Server) *roomRemoteService {
	svc := &roomRemoteService{
		s:            s,
		dispatchWake: make(chan struct{}, 1),
		turnWait:     map[string]chan roomremote.TurnResult{},
		joinWait:     map[string]chan roomremote.JoinResult{},
		presence:     map[string]presenceEntry{},
	}
	svc.store = &roomremote.Store{DB: func() *sql.DB { return s.DB() }, Dir: s.cfg.DataDir}
	svc.peerFunc = func() roomPeer {
		if s.Relay == nil {
			return nil
		}
		c := s.Relay.Main()
		if c == nil {
			return nil
		}
		return c
	}
	svc.queue = roomremote.NewTurnQueue(roomremote.TurnQueueConfig{
		LeaseTTL: 10 * time.Minute,
		Execute:  svc.executeLocalTurn,
	})
	return svc
}

func (svc *roomRemoteService) attach() {
	if svc.s.Bots == nil {
		return
	}
	svc.watchApprovals()
	go svc.syncLoop()
	go svc.dispatchLoop()
	go svc.heartbeatLoop()
	svc.s.Bots.SetRemoteRunner(svc)
	svc.s.Bots.SetRemotePresence(svc.online)
	svc.s.Bots.SetRemotePresenceState(svc.presenceState)
	svc.s.Bots.SetRemoteQueueCounts(svc.queueCounts)
	svc.s.Bots.SetLocalDevice(func() (string, string) {
		p := svc.peer()
		if p == nil {
			return "", ""
		}
		return p.DeviceID(), p.DeviceLabel()
	})
}

func (svc *roomRemoteService) db(ctx context.Context) (*sql.DB, error) {
	svc.s.openDB()
	db := svc.s.DB()
	if db == nil {
		return nil, errors.New("database unavailable")
	}
	if err := bots.EnsureTables(ctx, db); err != nil {
		return nil, err
	}
	if err := roomremote.EnsureTables(ctx, db); err != nil {
		return nil, err
	}
	return db, nil
}

func (svc *roomRemoteService) peer() roomPeer {
	svc.peerMu.Lock()
	fn := svc.peerFunc
	svc.peerMu.Unlock()
	if fn == nil {
		return nil
	}
	return fn()
}

func (svc *roomRemoteService) setPeer(p roomPeer) {
	svc.peerMu.Lock()
	svc.peerFunc = func() roomPeer { return p }
	svc.peerMu.Unlock()
}

func peerFrameID(prefix string) string {
	b := make([]byte, 8)
	_, _ = rand.Read(b)
	return prefix + "-" + hex.EncodeToString(b)
}

func (svc *roomRemoteService) sendPeerPayload(ctx context.Context, to, prefix string, v any) error {
	p := svc.peer()
	if p == nil {
		return mobilerelay.ErrPeerOffline
	}
	data, err := roomremote.EncodePeer(v)
	if err != nil {
		return err
	}
	return p.SendPeer(ctx, to, peerFrameID(prefix), string(data))
}

type presenceEntry struct {
	online     bool
	deviceName string
}

func (svc *roomRemoteService) online(deviceID string) (bool, string, bool) {
	svc.presenceMu.RLock()
	defer svc.presenceMu.RUnlock()
	e, ok := svc.presence[deviceID]
	return e.online, e.deviceName, ok
}

// deviceNameFor resolves a device label from cached presence, refreshing
// once from the relay when the cache has no name for it.
func (svc *roomRemoteService) deviceNameFor(ctx context.Context, deviceID string) string {
	if _, name, known := svc.online(deviceID); known && name != "" {
		return name
	}
	if _, err := svc.refreshPresence(ctx); err != nil {
		return ""
	}
	_, name, _ := svc.online(deviceID)
	return name
}

func (svc *roomRemoteService) refreshPresence(ctx context.Context) ([]mobilerelay.PresenceAgent, error) {
	p := svc.peer()
	if p == nil {
		return nil, mobilerelay.ErrPeerOffline
	}
	agents, err := p.Presence(ctx)
	if err != nil {
		return nil, err
	}
	svc.presenceMu.Lock()
	for _, a := range agents {
		name := a.Device
		if name == "" {
			name = a.Name
		}
		svc.presence[a.ID] = presenceEntry{online: a.Online, deviceName: name}
	}
	svc.presenceMu.Unlock()
	return agents, nil
}

func (svc *roomRemoteService) identity() map[string]any {
	p := svc.peer()
	out := map[string]any{"deviceId": "", "deviceName": "", "relayUrl": "", "connected": false}
	if p == nil {
		return out
	}
	out["deviceId"] = p.DeviceID()
	out["deviceName"] = p.DeviceLabel()
	out["device"] = p.DeviceLabel()
	out["relayUrl"] = p.ServerURL()
	out["connected"] = true
	return out
}

// CreateConnection mints a room access link for another computer.
func (svc *roomRemoteService) CreateConnection(ctx context.Context, roomID, label string, ttl time.Duration) (*roomremote.CreatedConnection, error) {
	if svc.s.Bots == nil || !svc.s.Bots.IsRoom(ctx, roomID) {
		return nil, errors.New("Bot room not found")
	}
	p := svc.peer()
	if p == nil {
		return nil, errors.New("remote relay is not configured")
	}
	if _, err := svc.db(ctx); err != nil {
		return nil, err
	}
	return svc.store.Create(ctx, roomID, label, ttl, p.ServerURL(), p.DeviceID())
}

func (svc *roomRemoteService) ListConnections(ctx context.Context, roomID string) ([]roomremote.Connection, error) {
	if _, err := svc.db(ctx); err != nil {
		return nil, err
	}
	return svc.store.List(ctx, roomID)
}

func (svc *roomRemoteService) RevokeConnection(ctx context.Context, roomID, id string) (*roomremote.Connection, error) {
	if _, err := svc.db(ctx); err != nil {
		return nil, err
	}
	return svc.store.Revoke(ctx, roomID, id)
}

// JoinConnection sends a join request over the relay to the link's host and
// waits for its answer. Offline fails immediately, never a fake join.
func (svc *roomRemoteService) JoinConnection(ctx context.Context, rawLink string) (*roomremote.JoinResult, error) {
	link, err := roomremote.ParseJoinLink(rawLink)
	if err != nil {
		return nil, err
	}
	p := svc.peer()
	if p == nil {
		return nil, mobilerelay.ErrPeerOffline
	}
	if link.HostDeviceID == p.DeviceID() {
		return nil, errors.New("cannot join a room on this same device")
	}
	if _, err := svc.db(ctx); err != nil {
		return nil, err
	}
	botsList, err := svc.s.Bots.Registry.ListBots(ctx, false)
	if err != nil {
		return nil, err
	}
	roster := make([]roomremote.RemoteBot, 0, len(botsList))
	for _, b := range botsList {
		if !b.Enabled {
			continue
		}
		rb := roomremote.RemoteBot{
			BotID: b.ID, Slug: b.Slug, Name: b.Name, Avatar: b.Avatar,
			Color: b.Color, Description: b.Description, Enabled: true,
		}
		if b.Model != nil {
			rb.Model = *b.Model
		}
		roster = append(roster, rb)
	}
	reqID := peerFrameID("join")
	req := roomremote.JoinRequest{
		V: roomremote.ProtocolVersion, Kind: roomremote.KindRoomJoin, RequestID: reqID,
		Code: link.Code, RoomID: link.RoomThreadID, DeviceName: p.DeviceLabel(), Bots: roster,
	}
	wait := make(chan roomremote.JoinResult, 1)
	svc.pendingMu.Lock()
	svc.joinWait[reqID] = wait
	svc.pendingMu.Unlock()
	defer func() {
		svc.pendingMu.Lock()
		delete(svc.joinWait, reqID)
		svc.pendingMu.Unlock()
	}()
	if err := svc.sendPeerPayload(ctx, link.HostDeviceID, "join", req); err != nil {
		return nil, err
	}
	timer := time.NewTimer(20 * time.Second)
	defer timer.Stop()
	select {
	case res := <-wait:
		if !res.OK {
			return &res, errors.New(res.Error)
		}
		// Mirror the joined room locally right away so this device's
		// sidebar shows it; the host's sync snapshot fills in roster
		// and messages moments later.
		if res.RoomThreadID != "" {
			sync := &roomremote.RoomSync{
				V: roomremote.ProtocolVersion, Kind: roomremote.KindRoomSync,
				RoomID: res.RoomThreadID, Title: res.RoomTitle,
				HostDeviceID: res.HostDeviceID, HostName: res.HostName,
			}
			if sync.HostDeviceID == "" {
				sync.HostDeviceID = link.HostDeviceID
			}
			if _, err := svc.applyRoomSync(ctx, sync); err != nil {
				log.Printf("[room-remote] mirror joined room %s: %v", res.RoomThreadID, err)
			}
		}
		return &res, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-timer.C:
		return nil, fmt.Errorf("%w: join result timeout", mobilerelay.ErrPeerOffline)
	}
}

// handlePeerFrame is called on the relay reader goroutine; it must not block
// on SendPeer, which waits for the reader to see peerack.
func (svc *roomRemoteService) handlePeerFrame(pf mobilerelay.PeerFrame) {
	go svc.handlePeer(pf)
}

func (svc *roomRemoteService) handlePeer(pf mobilerelay.PeerFrame) {
	if strings.TrimSpace(pf.From) == "" {
		return
	}
	svc.presenceMu.Lock()
	e := svc.presence[pf.From]
	e.online = true
	if pf.Device != "" {
		e.deviceName = pf.Device
	}
	svc.presence[pf.From] = e
	svc.presenceMu.Unlock()
	svc.notePeerFrame(pf.From)
	svc.wakeDispatcher()
	payload := pf.S
	if payload == "" && pf.B != "" {
		payload = pf.B
	}
	env, err := roomremote.DecodeEnvelope([]byte(payload))
	if err != nil {
		log.Printf("[room-remote] peer %s: bad payload: %v", pf.From, err)
		return
	}
	switch env.Kind {
	case roomremote.KindRoomTurn:
		svc.handleIncomingTurn(pf, []byte(payload))
	case roomremote.KindRoomTurnResult:
		var res roomremote.TurnResult
		if roomremote.DecodePeer([]byte(payload), &res) == nil {
			svc.onTurnResult(res)
		}
	case roomremote.KindRoomTurnAck:
		var ack roomremote.TurnAck
		if roomremote.DecodePeer([]byte(payload), &ack) == nil {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			if _, err := svc.db(ctx); err == nil {
				_ = svc.store.MarkDispatchAcked(ctx, ack.RequestID)
			}
			cancel()
		}
	case roomremote.KindRoomPing:
		svc.handlePing(pf, []byte(payload))
	case roomremote.KindRoomPong:
		svc.handlePong(pf, []byte(payload))
	case roomremote.KindRoomAttachmentHave:
		svc.handleAttachmentHave(pf, []byte(payload))
	case roomremote.KindRoomAttachmentHaveResult:
		svc.resolveAttachmentHave([]byte(payload))
	case roomremote.KindRoomAttachmentChunk:
		svc.handleAttachmentChunk(pf, []byte(payload))
	case roomremote.KindRoomAttachmentChunkAck:
		svc.resolveAttachmentChunkAck([]byte(payload))
	case roomremote.KindRoomAttachmentPull:
		svc.handleAttachmentPull(pf, []byte(payload))
	case roomremote.KindRoomAuditEvent:
		svc.handleAuditEvent(pf, []byte(payload))
	case roomremote.KindRoomJoin:
		svc.handleIncomingJoin(pf, []byte(payload))
	case roomremote.KindRoomJoinResult:
		var res roomremote.JoinResult
		if roomremote.DecodePeer([]byte(payload), &res) == nil {
			svc.resolveJoin(res)
		}
	case roomremote.KindRoomApprovalRequest:
		svc.handleIncomingApproval(pf, []byte(payload))
	case roomremote.KindRoomApprovalResult:
		svc.handleIncomingApprovalResult(pf, []byte(payload))
	case roomremote.KindRoomModels:
		svc.handleIncomingModels(pf, []byte(payload))
	case roomremote.KindRoomModelSet:
		svc.handleIncomingModelSet(pf, []byte(payload))
	case roomremote.KindRoomModelSetResult:
		var res roomremote.ModelSetResult
		if roomremote.DecodePeer([]byte(payload), &res) == nil {
			svc.resolveModelSet(res)
		}
	case roomremote.KindRoomModelsResult:
		var res roomremote.ModelsResult
		if roomremote.DecodePeer([]byte(payload), &res) == nil {
			svc.resolveModels(res)
		}
	case roomremote.KindRoomSync:
		svc.handleRoomSync([]byte(payload))
	case roomremote.KindRoomUserMessage:
		svc.handleRoomUserMessage([]byte(payload))
	case roomremote.KindRoomMessage:
		var msg roomremote.RouterMessage
		if roomremote.DecodePeer([]byte(payload), &msg) == nil && svc.s.Bots != nil {
			if _, err := svc.s.Bots.OnRouterMessage(context.Background(), msg.RoomID, msg.Text); err != nil {
				log.Printf("[room-remote] router message from %s: %v", pf.From, err)
			}
		}
	}
}

func (svc *roomRemoteService) resolveTurn(res roomremote.TurnResult) { svc.onTurnResult(res) }

func (svc *roomRemoteService) resolveJoin(res roomremote.JoinResult) {
	svc.pendingMu.Lock()
	ch := svc.joinWait[res.RequestID]
	delete(svc.joinWait, res.RequestID)
	svc.pendingMu.Unlock()
	if ch != nil {
		select {
		case ch <- res:
		default:
		}
	}
}
