package roomremote

import (
	"context"
	"path/filepath"
	"strings"
	"testing"
)

func TestAttachmentHashChunkResumeVerify(t *testing.T) {
	ctx := context.Background()
	s := dispatchTestStore(t, filepath.Join(t.TempDir(), "a.db"))
	s.Dir = t.TempDir()
	data := []byte(strings.Repeat("alma-attachment-", 10000)) // 160KB, 2 chunks
	ref, err := s.PutAttachment(ctx, data, "text/plain", "log.txt")
	if err != nil {
		t.Fatal(err)
	}
	if ref.Sha256 != Sha256Hex(data) || !s.HasAttachment(ref.Sha256, ref.Size) {
		t.Fatalf("ref=%+v", ref)
	}
	// Receiving side: partial then resume.
	r := dispatchTestStore(t, filepath.Join(t.TempDir(), "b.db"))
	r.Dir = t.TempDir()
	half := int64(100000)
	have, complete, err := r.WriteAttachmentChunk(ctx, AttachmentChunk{
		Sha256: ref.Sha256, Offset: 0, Total: ref.Size, MediaType: "text/plain", Filename: "log.txt",
	}, data[:half])
	if err != nil || complete || have != half {
		t.Fatalf("partial have=%d complete=%v err=%v", have, complete, err)
	}
	if got := r.AttachmentHaveBytes(ref.Sha256); got != half {
		t.Fatalf("haveBytes=%d want %d (resume point)", got, half)
	}
	have, complete, err = r.WriteAttachmentChunk(ctx, AttachmentChunk{
		Sha256: ref.Sha256, Offset: half, Total: ref.Size,
	}, data[half:])
	if err != nil || !complete || have != ref.Size {
		t.Fatalf("resume have=%d complete=%v err=%v", have, complete, err)
	}
	got, err := r.ReadAttachment(ref.Sha256)
	if err != nil || string(got) != string(data) {
		t.Fatalf("read back err=%v equal=%v", err, string(got) == string(data))
	}
	// Corrupt chunk: explicit hash mismatch, partial deleted.
	bad := AttachmentChunk{Sha256: Sha256Hex([]byte("expected")), Offset: 0, Total: 5}
	if _, _, err := r.WriteAttachmentChunk(ctx, bad, []byte("wrong")); err == nil ||
		!strings.Contains(err.Error(), "hash mismatch") {
		t.Fatalf("corrupt err=%v want hash mismatch", err)
	}
	if r.AttachmentHaveBytes(bad.Sha256) != 0 {
		t.Fatal("corrupt partial not deleted")
	}
}
