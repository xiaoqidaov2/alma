package mobilerelay

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/yetone/alma/server-go/internal/jsonx"
)

func TestClientRegisterIncludesDeviceAndPeerAckErr(t *testing.T) {
	relay := newMockRelay(t)
	inbound := make(chan PeerFrame, 4)
	c := startClient(t, ClientConfig{
		ServerURL: relay.srv.URL, ConnectCode: "peer-code", RegistrationKey: "rk",
		DeviceName: "Cloud Alma", Device: "cloud-pc",
		OnPeer: func(pf PeerFrame) { inbound <- pf },
	}, fastTiming)
	a := relay.accept(t)
	reg := a.nextJSON(t, "register")
	if reg.Val("name") != "Cloud Alma" || reg.Val("device") != "cloud-pc" || reg.Val("key") != "rk" {
		t.Fatalf("register %s", jsonx.Marshal(reg))
	}
	a.sendJSON(t, "t", "registered", "proto", 3.0)
	waitState(t, c, "connected")

	// SendPeer waits for relay peerack.
	ackErr := make(chan error, 1)
	go func() {
		ackErr <- c.SendPeer(context.Background(), "target-device", "req-1", `{"kind":"room.turn"}`)
	}()
	peer := a.nextJSON(t, "peer")
	if peer.Val("to") != "target-device" || peer.Val("id") != "req-1" || peer.Val("s") != `{"kind":"room.turn"}` {
		t.Fatalf("peer frame %s", jsonx.Marshal(peer))
	}
	a.sendJSON(t, "t", "peerack", "id", "req-1", "to", "target-device")
	if err := <-ackErr; err != nil {
		t.Fatalf("SendPeer ack: %v", err)
	}

	// Offline peererr is returned as ErrPeerOffline immediately.
	go func() {
		ackErr <- c.SendPeer(context.Background(), "offline-device", "req-2", `{}`)
	}()
	_ = a.nextJSON(t, "peer")
	a.sendJSON(t, "t", "peererr", "id", "req-2", "error", "offline")
	if err := <-ackErr; !errors.Is(err, ErrPeerOffline) {
		t.Fatalf("offline err = %v, want ErrPeerOffline", err)
	}

	// Inbound peer frame carries relay-derived From and reaches OnPeer.
	a.sendJSON(t, "t", "peer", "from", "remote-hash", "to", c.DeviceID(), "id", "p1",
		"s", `{"kind":"room.turn.result"}`, "name", "Company", "device", "company-pc")
	select {
	case pf := <-inbound:
		if pf.From != "remote-hash" || pf.ID != "p1" || pf.S != `{"kind":"room.turn.result"}` || pf.Device != "company-pc" {
			t.Fatalf("inbound peer = %+v", pf)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("no inbound peer frame")
	}
	c.Stop()
	// Stopped client cannot pretend delivery succeeded.
	if err := c.SendPeer(context.Background(), "target-device", "req-3", `{}`); !errors.Is(err, ErrPeerOffline) {
		t.Fatalf("stopped SendPeer err = %v", err)
	}
}

func TestClientPresenceAuthAndDecode(t *testing.T) {
	var gotAuth string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/presence" {
			http.NotFound(w, r)
			return
		}
		gotAuth = r.Header.Get("Authorization")
		_, _ = io.WriteString(w, `{"ok":true,"agents":[{"id":"a1","name":"Cloud","device":"cloud-pc","online":true,"registeredAt":10}]}`)
	}))
	defer srv.Close()
	c := NewClient(ClientConfig{ServerURL: srv.URL, ConnectCode: "c", RegistrationKey: "secret-rk"})
	agents, err := c.Presence(context.Background())
	if err != nil {
		t.Fatalf("Presence: %v", err)
	}
	if gotAuth != "Bearer secret-rk" || len(agents) != 1 || agents[0].ID != "a1" || agents[0].Device != "cloud-pc" || !agents[0].Online {
		t.Fatalf("auth=%q agents=%+v", gotAuth, agents)
	}
	if c.DeviceID() != sha("c") {
		t.Fatalf("DeviceID = %s", c.DeviceID())
	}
}
