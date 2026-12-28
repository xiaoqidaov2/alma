package server

import (
	"testing"

	"github.com/yetone/alma/server-go/internal/jsonx"
)

func TestRoomAuthorDistinguishesRouterAndRemoteBot(t *testing.T) {
	routerMsg, _ := jsonx.Parse([]byte(`{"role":"assistant","parts":[{"type":"text","text":"dispatch"}]}`))
	routerMd, _ := jsonx.Parse([]byte(`{"source":"room-router","senderKind":"router"}`))
	rm, _ := jsonx.AsObject(routerMsg)
	rmd, _ := jsonx.AsObject(routerMd)
	line := roomAuthor(rm, rmd)
	if line.Kind != "router" || line.BotID != "" {
		t.Fatalf("router line = %+v", line)
	}
	botMsg, _ := jsonx.Parse([]byte(`{"role":"assistant","parts":[{"type":"text","text":"done"}]}`))
	botMd, _ := jsonx.Parse([]byte(`{"source":"bot-room","botAuthor":{"botId":"dev-1","memberKey":"company-device:dev-1","slug":"developer-company","name":"Company Dev","deviceId":"company-device","deviceName":"company-pc","remote":true}}`))
	bm, _ := jsonx.AsObject(botMsg)
	bmd, _ := jsonx.AsObject(botMd)
	line = roomAuthor(bm, bmd)
	if line.Kind != "bot" || line.BotID != "company-device:dev-1" || !line.Remote || line.DeviceName != "company-pc" || line.Name != "Company Dev" {
		t.Fatalf("remote bot line = %+v", line)
	}
	userMsg, _ := jsonx.Parse([]byte(`{"role":"user","parts":[{"type":"text","text":"hi"}]}`))
	um, _ := jsonx.AsObject(userMsg)
	if got := roomAuthor(um, jsonx.NewObject()); got.Kind != "human" {
		t.Fatalf("user line = %+v", got)
	}
}
