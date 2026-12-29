package server

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/yetone/alma/server-go/internal/mobilerelay"
	"github.com/yetone/alma/server-go/internal/roomremote"
)

// Attachment hash pull (stage 3.2). Before dispatch, file parts are
// stored by sha256 on the host; the peer reports what it already has and
// only missing bytes travel in 128KiB chunks (relay cap 256KiB), resuming
// from partial bytes. The turn then carries hash refs instead of inline
// data URLs or host-local gallery URLs the peer cannot open. Peers
// without the capability keep the legacy inline form.

const attachmentChunkBytes = 128 * 1024

func (svc *roomRemoteService) resolvePartBytes(part map[string]any) ([]byte, bool) {
	url, _ := part["url"].(string)
	if strings.HasPrefix(url, "data:") {
		comma := strings.Index(url, ",")
		if comma < 0 {
			return nil, false
		}
		data, err := base64.StdEncoding.DecodeString(url[comma+1:])
		return data, err == nil
	}
	if i := strings.Index(url, "/api/gallery/cache/"); i >= 0 && svc.s.cfg.DataDir != "" {
		name := filepath.Base(url[i+len("/api/gallery/cache/"):])
		if name != "" && name != "." {
			data, err := os.ReadFile(filepath.Join(svc.s.cfg.DataDir, "gallery_cache", name))
			return data, err == nil
		}
	}
	return nil, false
}

func (svc *roomRemoteService) syncAttachments(ctx context.Context, deviceID string, wire *roomremote.TurnRequest) error {
	if len(wire.Files) == 0 || !svc.peerCap(deviceID, roomremote.CapAttachmentHash) {
		return nil // legacy peer: inline parts as before
	}
	if _, err := svc.db(ctx); err != nil {
		return err
	}
	type pending struct {
		part map[string]any
		ref  roomremote.AttachmentRef
		data []byte
	}
	var pend []pending
	for _, f := range wire.Files {
		part, ok := f.(map[string]any)
		if !ok {
			continue
		}
		if sha, _ := part["sha256"].(string); sha != "" {
			if data, err := svc.store.ReadAttachment(sha); err == nil {
				media, _ := part["mediaType"].(string)
				name, _ := part["filename"].(string)
				pend = append(pend, pending{part, roomremote.AttachmentRef{
					Sha256: sha, Size: int64(len(data)), MediaType: media, Filename: name,
				}, data})
			}
			continue
		}
		data, ok := svc.resolvePartBytes(part)
		if !ok {
			continue // unresolvable part travels as-is; peer reports it
		}
		media, _ := part["mediaType"].(string)
		name, _ := part["filename"].(string)
		ref, err := svc.store.PutAttachment(ctx, data, media, name)
		if err != nil {
			return err
		}
		pend = append(pend, pending{part, ref, data})
	}
	if len(pend) == 0 {
		return nil
	}
	// Ask what the peer already has.
	reqID := peerFrameID("atthave")
	refs := make([]roomremote.AttachmentRef, 0, len(pend))
	for _, p := range pend {
		refs = append(refs, p.ref)
	}
	wait := make(chan roomremote.AttachmentHaveResult, 1)
	svc.attachMu.Lock()
	if svc.attachHaveWait == nil {
		svc.attachHaveWait = map[string]chan roomremote.AttachmentHaveResult{}
	}
	svc.attachHaveWait[reqID] = wait
	svc.attachMu.Unlock()
	defer func() {
		svc.attachMu.Lock()
		delete(svc.attachHaveWait, reqID)
		svc.attachMu.Unlock()
	}()
	hctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	if err := svc.sendPeerPayload(hctx, deviceID, "atthave", roomremote.AttachmentHave{
		V: roomremote.ProtocolVersion, Kind: roomremote.KindRoomAttachmentHave,
		RequestID: reqID, Refs: refs,
	}); err != nil {
		return err
	}
	var have map[string]int64
	select {
	case res := <-wait:
		have = res.Have
	case <-hctx.Done():
		return errors.New("attachment have-check timed out")
	}
	for _, p := range pend {
		held := have[p.ref.Sha256]
		if held >= p.ref.Size {
			continue // peer already has it; zero bytes travel
		}
		if err := svc.sendAttachmentChunks(ctx, deviceID, p.ref, p.data, held); err != nil {
			return err
		}
		svc.audit(wire.RoomID, deviceID, wire.BotID, wire.Author, wire.Model,
			"attachment.transfer", fmt.Sprintf("sha256=%s size=%d resumedFrom=%d", p.ref.Sha256, p.ref.Size, held))
	}
	// Rewrite parts to hash refs: no inline bytes, no host-local URL.
	for _, p := range pend {
		delete(p.part, "url")
		p.part["sha256"] = p.ref.Sha256
		p.part["size"] = p.ref.Size
	}
	return nil
}

func (svc *roomRemoteService) sendAttachmentChunks(ctx context.Context, deviceID string, ref roomremote.AttachmentRef, data []byte, from int64) error {
	for offset := from; offset < int64(len(data)); {
		end := offset + attachmentChunkBytes
		if end > int64(len(data)) {
			end = int64(len(data))
		}
		reqID := peerFrameID("attchunk")
		wait := make(chan roomremote.AttachmentChunkAck, 1)
		svc.attachMu.Lock()
		if svc.attachChunkWait == nil {
			svc.attachChunkWait = map[string]chan roomremote.AttachmentChunkAck{}
		}
		svc.attachChunkWait[reqID] = wait
		svc.attachMu.Unlock()
		cctx, cancel := context.WithTimeout(ctx, 30*time.Second)
		err := svc.sendPeerPayload(cctx, deviceID, "attchunk", roomremote.AttachmentChunk{
			V: roomremote.ProtocolVersion, Kind: roomremote.KindRoomAttachmentChunk,
			RequestID: reqID, Sha256: ref.Sha256, Offset: offset, Total: ref.Size,
			MediaType: ref.MediaType, Filename: ref.Filename,
			DataB64: base64.StdEncoding.EncodeToString(data[offset:end]),
		})
		if err == nil {
			select {
			case ack := <-wait:
				if ack.Error != "" {
					err = errors.New("attachment chunk rejected: " + ack.Error)
				} else if end == int64(len(data)) && !ack.Complete {
					err = errors.New("attachment transfer not verified complete by peer")
				}
			case <-cctx.Done():
				err = errors.New("attachment chunk ack timed out")
			}
		}
		cancel()
		svc.attachMu.Lock()
		delete(svc.attachChunkWait, reqID)
		svc.attachMu.Unlock()
		if err != nil {
			return err
		}
		offset = end
	}
	return nil
}

func (svc *roomRemoteService) handleAttachmentHave(pf mobilerelay.PeerFrame, raw []byte) {
	var req roomremote.AttachmentHave
	if roomremote.DecodePeer(raw, &req) != nil {
		return
	}
	have := map[string]int64{}
	for _, ref := range req.Refs {
		have[ref.Sha256] = svc.store.AttachmentHaveBytes(ref.Sha256)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_ = svc.sendPeerPayload(ctx, pf.From, "atthaveres", roomremote.AttachmentHaveResult{
		V: roomremote.ProtocolVersion, Kind: roomremote.KindRoomAttachmentHaveResult,
		RequestID: req.RequestID, Have: have,
	})
}

func (svc *roomRemoteService) resolveAttachmentHave(raw []byte) {
	var res roomremote.AttachmentHaveResult
	if roomremote.DecodePeer(raw, &res) != nil {
		return
	}
	svc.attachMu.Lock()
	wait := svc.attachHaveWait[res.RequestID]
	svc.attachMu.Unlock()
	if wait != nil {
		select {
		case wait <- res:
		default:
		}
	}
}

func (svc *roomRemoteService) handleAttachmentChunk(pf mobilerelay.PeerFrame, raw []byte) {
	var chunk roomremote.AttachmentChunk
	if roomremote.DecodePeer(raw, &chunk) != nil {
		return
	}
	ack := roomremote.AttachmentChunkAck{
		V: roomremote.ProtocolVersion, Kind: roomremote.KindRoomAttachmentChunkAck,
		RequestID: chunk.RequestID, Sha256: chunk.Sha256,
	}
	data, err := base64.StdEncoding.DecodeString(chunk.DataB64)
	if err != nil {
		ack.Error = "bad chunk encoding"
	} else {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		if _, derr := svc.db(ctx); derr == nil {
			ack.HaveBytes, ack.Complete, err = svc.store.WriteAttachmentChunk(ctx, chunk, data)
		} else {
			err = derr
		}
		cancel()
		if err != nil {
			ack.Error = err.Error()
			svc.audit("", pf.From, "", "", "", "attachment.verify_fail",
				"sha256="+chunk.Sha256+" error="+err.Error())
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_ = svc.sendPeerPayload(ctx, pf.From, "attchunkack", ack)
}

func (svc *roomRemoteService) resolveAttachmentChunkAck(raw []byte) {
	var ack roomremote.AttachmentChunkAck
	if roomremote.DecodePeer(raw, &ack) != nil {
		return
	}
	svc.attachMu.Lock()
	wait := svc.attachChunkWait[ack.RequestID]
	svc.attachMu.Unlock()
	if wait != nil {
		select {
		case wait <- ack:
		default:
		}
	}
}

// materializeAttachments rewrites hash-ref parts to local gallery URLs on
// the executing device, verifying bytes first. A missing/corrupt
// attachment is an explicit turn error, never a silent drop.
func (svc *roomRemoteService) materializeAttachments(req *roomremote.TurnRequest) error {
	for _, f := range req.Files {
		part, ok := f.(map[string]any)
		if !ok {
			continue
		}
		sha, _ := part["sha256"].(string)
		if sha == "" {
			continue
		}
		data, err := svc.store.ReadAttachment(sha)
		if err != nil {
			return fmt.Errorf("attachment %s unavailable on this device: %w", sha, err)
		}
		name, _ := part["filename"].(string)
		ext := filepath.Ext(name)
		if svc.s.cfg.DataDir == "" {
			return errors.New("attachment materialize: data dir unavailable")
		}
		dir := filepath.Join(svc.s.cfg.DataDir, "gallery_cache")
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return err
		}
		fileName := sha + ext
		if err := os.WriteFile(filepath.Join(dir, fileName), data, 0o644); err != nil {
			return err
		}
		port := svc.s.cfg.PublicPort
		if port <= 0 {
			port = 23001
		}
		part["url"] = fmt.Sprintf("http://localhost:%d/api/gallery/cache/%s", port, fileName)
	}
	return nil
}

// --- Attachment viewing (stage 3.2 UI): a synced room message carries
// the host's localhost gallery URL, which names a file on the host, not
// on this device. Mirror copies rewrite sha256 file parts to this
// device's own attachment endpoint; the endpoint serves held bytes, or
// pulls them from the room host on first view (hash-verified chunks),
// so desktop and phone viewers open the real file on every device.

// rewriteSyncAttachments points sha256 file parts at this device's
// attachment endpoint. Parts without a hash (legacy inline) are untouched.
func (svc *roomRemoteService) rewriteSyncAttachments(message, roomID string) string {
	if !strings.Contains(message, `"sha256"`) {
		return message
	}
	dec := json.NewDecoder(strings.NewReader(message))
	dec.UseNumber()
	var msg map[string]any
	if dec.Decode(&msg) != nil {
		return message
	}
	parts, _ := msg["parts"].([]any)
	changed := false
	port := svc.s.cfg.PublicPort
	if port <= 0 {
		port = 23001
	}
	for _, p := range parts {
		part, _ := p.(map[string]any)
		if part == nil || part["type"] != "file" {
			continue
		}
		sha, _ := part["sha256"].(string)
		if len(sha) != 64 {
			continue
		}
		part["url"] = fmt.Sprintf("http://127.0.0.1:%d/api/rooms/%s/attachments/%s", port, roomID, sha)
		changed = true
	}
	if !changed {
		return message
	}
	out, err := json.Marshal(msg)
	if err != nil {
		return message
	}
	return string(out)
}

// handleAttachmentPull streams a held attachment to the asking mirror.
func (svc *roomRemoteService) handleAttachmentPull(pf mobilerelay.PeerFrame, raw []byte) {
	var req roomremote.AttachmentPull
	if roomremote.DecodePeer(raw, &req) != nil || len(req.Sha256) != 64 {
		return
	}
	go func() {
		data, err := svc.store.ReadAttachment(req.Sha256)
		if err != nil {
			return // not held here; the asker reports it unavailable
		}
		media, name, _ := svc.store.AttachmentMeta(req.Sha256)
		from := req.HaveBytes
		if from < 0 || from >= int64(len(data)) {
			from = 0
		}
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()
		ref := roomremote.AttachmentRef{Sha256: req.Sha256, Size: int64(len(data)), MediaType: media, Filename: name}
		if err := svc.sendAttachmentChunks(ctx, pf.From, ref, data, from); err == nil {
			svc.audit(req.RoomID, pf.From, "", "", "", "attachment.pull",
				fmt.Sprintf("sha256=%s size=%d resumedFrom=%d", req.Sha256, len(data), from))
		}
	}()
}

// pullAttachment asks the room host for bytes this device does not hold
// and waits for the verified chunk stream to land in the store.
func (svc *roomRemoteService) pullAttachment(ctx context.Context, roomID, sha string) error {
	j := svc.joinedHost(ctx, roomID)
	if j == nil || j.HostDeviceID == "" {
		return errors.New("attachment not on this device and no room host to pull from")
	}
	if err := svc.sendPeerPayload(ctx, j.HostDeviceID, "attpull", roomremote.AttachmentPull{
		V: roomremote.ProtocolVersion, Kind: roomremote.KindRoomAttachmentPull,
		RoomID: roomID, Sha256: sha, HaveBytes: svc.store.AttachmentHaveBytes(sha),
	}); err != nil {
		return err
	}
	deadline := time.Now().Add(25 * time.Second)
	for time.Now().Before(deadline) {
		if _, err := svc.store.ReadAttachment(sha); err == nil {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(200 * time.Millisecond):
		}
	}
	return errors.New("attachment pull timed out (host offline or does not hold it)")
}
