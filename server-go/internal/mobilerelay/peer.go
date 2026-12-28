package mobilerelay

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/coder/websocket"
	"github.com/yetone/alma/server-go/internal/jsonx"
)

// ErrPeerOffline is returned when the relay says the target agent is offline
// or our own relay socket is not connected. Callers must report it, never
// pretend the peer received the turn.
var ErrPeerOffline = errors.New("peer offline")

const maxPeerPayload = 256 * 1024

// PeerFrame is a relay-forwarded agent-to-agent frame. From is derived by the
// relay from the sender's authenticated tunnel; never trust a payload From.
type PeerFrame struct {
	From   string
	To     string
	ID     string
	S      string
	B      string
	Name   string
	Device string
}

type peerReply struct {
	ok  bool
	err string
}

// DeviceID is this computer's relay identity (the token hash).
func (c *Client) DeviceID() string { return c.tokenHash() }

// ServerURL is the relay base URL this client dials.
func (c *Client) ServerURL() string { return c.cfg.ServerURL }

// DeviceLabel is the presence device label this client registers.
func (c *Client) DeviceLabel() string {
	if c.cfg.Device != "" {
		return c.cfg.Device
	}
	if c.cfg.DeviceName != "" {
		return c.cfg.DeviceName
	}
	return "Alma Desktop"
}

// SendPeer sends one JSON/string payload to another registered agent and
// waits for the relay's peerack or peererr. Offline fails immediately.
func (c *Client) SendPeer(ctx context.Context, to, id, payload string) error {
	to = strings.TrimSpace(to)
	id = strings.TrimSpace(id)
	if to == "" || id == "" {
		return errors.New("peer target and id are required")
	}
	if len(id) > 128 {
		return errors.New("peer id is too long")
	}
	if len(payload) > maxPeerPayload {
		return errors.New("peer payload too large")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	wait := make(chan peerReply, 1)
	c.peerMu.Lock()
	if _, exists := c.peerWait[id]; exists {
		c.peerMu.Unlock()
		return fmt.Errorf("peer id %s is already in flight", id)
	}
	c.peerWait[id] = wait
	c.peerMu.Unlock()
	cleanup := func() {
		c.peerMu.Lock()
		if c.peerWait[id] == wait {
			delete(c.peerWait, id)
		}
		c.peerMu.Unlock()
	}
	defer cleanup()

	frame := map[string]any{"t": "peer", "to": to, "id": id, "s": payload}
	c.mu.Lock()
	rc := c.conn
	open := rc != nil && rc.open.Load()
	if open {
		rc.out.enqueue(websocket.MessageText, mustJSON(frame))
	}
	c.mu.Unlock()
	if !open {
		return ErrPeerOffline
	}
	timer := time.NewTimer(15 * time.Second)
	defer timer.Stop()
	select {
	case rep := <-wait:
		if rep.ok {
			return nil
		}
		if strings.Contains(strings.ToLower(rep.err), "offline") {
			return fmt.Errorf("%w: %s", ErrPeerOffline, rep.err)
		}
		return errors.New(rep.err)
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return fmt.Errorf("%w: no peerack", ErrPeerOffline)
	}
}

func mustJSON(v any) []byte {
	b, _ := json.Marshal(v)
	return b
}

func (c *Client) resolvePeer(id string, rep peerReply) {
	if id == "" {
		return
	}
	c.peerMu.Lock()
	ch := c.peerWait[id]
	if ch != nil {
		delete(c.peerWait, id)
	}
	c.peerMu.Unlock()
	if ch != nil {
		select {
		case ch <- rep:
		default:
		}
	}
}

func (c *Client) handlePeerFrame(frame *jsonx.Object) {
	if frame == nil || c.cfg.OnPeer == nil {
		return
	}
	pf := PeerFrame{
		From:   jsField(frame, "from"),
		To:     jsField(frame, "to"),
		ID:     jsField(frame, "id"),
		S:      jsField(frame, "s"),
		B:      jsField(frame, "b"),
		Name:   jsField(frame, "name"),
		Device: jsField(frame, "device"),
	}
	c.cfg.OnPeer(pf)
}

// PresenceAgent is one row from the relay's GET /presence.
type PresenceAgent struct {
	ID           string `json:"id"`
	Name         string `json:"name"`
	Device       string `json:"device"`
	Online       bool   `json:"online"`
	RegisteredAt int64  `json:"registeredAt"`
	LastSeen     int64  `json:"lastSeen"`
}

// Presence lists registered agents with their live online probe result.
func (c *Client) Presence(ctx context.Context) ([]PresenceAgent, error) {
	base := strings.TrimRight(strings.TrimSpace(c.cfg.ServerURL), "/")
	if strings.HasPrefix(base, "ws") {
		base = "http" + strings.TrimPrefix(base, "ws")
	}
	if base == "" {
		return nil, errors.New("relay server URL is not configured")
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, base+"/presence", nil)
	if err != nil {
		return nil, err
	}
	if c.cfg.RegistrationKey != "" {
		req.Header.Set("Authorization", "Bearer "+c.cfg.RegistrationKey)
	}
	hc := c.cfg.RelayHTTP
	if hc == nil {
		hc = http.DefaultClient
	}
	res, err := hc.Do(req)
	if err != nil {
		return nil, err
	}
	defer res.Body.Close()
	body, _ := io.ReadAll(io.LimitReader(res.Body, 1<<20))
	if res.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("presence HTTP %d", res.StatusCode)
	}
	var out struct {
		Agents []PresenceAgent `json:"agents"`
	}
	if err := json.Unmarshal(body, &out); err != nil {
		return nil, err
	}
	if out.Agents == nil {
		out.Agents = []PresenceAgent{}
	}
	return out.Agents, nil
}
