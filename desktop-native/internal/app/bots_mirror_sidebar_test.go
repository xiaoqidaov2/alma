package app

import (
	"encoding/json"
	"testing"

	"github.com/yetone/alma/desktop-native/internal/api"
)

// A mirrored room hosted on another device arrives as a plain
// thread_updated carrying the botRoom mark. The desktop must reload its
// rooms list then, or the mirror sits in the chat list instead of under
// Rooms (no #, no member count) until the next restart.
func TestBotRoomThreadSeenReloadsRooms(t *testing.T) {
	a := &App{}
	a.botRoomThreadSeen(api.Thread{ID: "mirror-1", Title: "小卡皮指挥部",
		Metadata: json.RawMessage(`{"botRoom":true,"joinedRemote":true,"hostName":"htch-runtime"}`)})
	if !a.bots.dirty {
		t.Fatal("botRoom thread event did not mark the rooms list for reload")
	}

	// A plain chat thread does not.
	b := &App{}
	b.botRoomThreadSeen(api.Thread{ID: "chat-1", Metadata: json.RawMessage(`{}`)})
	if b.bots.dirty {
		t.Fatal("plain thread marked the rooms list for reload")
	}

	// A room already listed does not reload again.
	c := &App{}
	c.bots.rooms = []api.BotRoom{{ThreadID: "mirror-1", Title: "小卡皮指挥部", JoinedRemote: true, HostName: "htch-runtime",
		Members: []api.BotRoomMember{{BotID: "alma"}, {BotID: "company-alma"}}}}
	c.botRoomThreadSeen(api.Thread{ID: "mirror-1", Metadata: json.RawMessage(`{"botRoom":true}`)})
	if c.bots.dirty {
		t.Fatal("already-listed room marked the rooms list for reload")
	}
	if !c.sbBotCardThread("mirror-1") {
		t.Fatal("listed mirror room must stay out of the plain chat list")
	}
}
