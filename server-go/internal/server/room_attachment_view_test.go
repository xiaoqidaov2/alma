package server

import (
	"strings"
	"testing"
)

// A mirror copy must not keep the host's localhost gallery URL (that
// file lives on the host); sha256 file parts point at this device's
// attachment endpoint, everything else is byte-identical.
func TestRewriteSyncAttachments(t *testing.T) {
	svc := &roomRemoteService{s: &Server{cfg: Config{PublicPort: 23001}}}
	sha := strings.Repeat("a", 64)
	msg := `{"id":"m1","role":"assistant","parts":[{"type":"text","text":"看图"},{"type":"file","filename":"x.png","mediaType":"image/png","url":"http://127.0.0.1:23001/api/gallery/cache/attachment-aaaa.png","sha256":"` + sha + `"}]}`
	got := svc.rewriteSyncAttachments(msg, "room1")
	want := "http://127.0.0.1:23001/api/rooms/room1/attachments/" + sha
	if !strings.Contains(got, want) || strings.Contains(got, "gallery/cache") {
		t.Fatalf("rewrite = %s, want url %s", got, want)
	}
	plain := `{"id":"m2","role":"assistant","parts":[{"type":"text","text":"hi"}]}`
	if svc.rewriteSyncAttachments(plain, "room1") != plain {
		t.Fatal("message without attachments must be untouched")
	}
}
