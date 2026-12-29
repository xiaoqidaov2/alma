package roomremote

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

// Attachment hash store (stage 3.2): bytes addressed by sha256 under
// <dataDir>/room_attachments/. A peer asks what the other side already
// has and only missing bytes travel, in chunks; a partial transfer
// resumes from the bytes already held, and completion is proven by
// re-hashing — a mismatch is an explicit error, never a silent bad file.

func validSha256(s string) bool {
	if len(s) != 64 {
		return false
	}
	for _, c := range s {
		if !(c >= '0' && c <= '9' || c >= 'a' && c <= 'f') {
			return false
		}
	}
	return true
}

func Sha256Hex(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func (s *Store) attachmentDir() (string, error) {
	if s == nil || strings.TrimSpace(s.Dir) == "" {
		return "", errors.New("roomremote: attachment dir unavailable")
	}
	dir := filepath.Join(s.Dir, "room_attachments")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return "", err
	}
	return dir, nil
}

func (s *Store) attachmentPath(sha string) (string, error) {
	if !validSha256(sha) {
		return "", fmt.Errorf("invalid sha256 %q", sha)
	}
	dir, err := s.attachmentDir()
	if err != nil {
		return "", err
	}
	return filepath.Join(dir, sha), nil
}

// PutAttachment stores bytes by hash and indexes them. Idempotent.
func (s *Store) PutAttachment(ctx context.Context, data []byte, mediaType, filename string) (AttachmentRef, error) {
	sha := Sha256Hex(data)
	ref := AttachmentRef{Sha256: sha, Size: int64(len(data)), MediaType: mediaType, Filename: filename}
	path, err := s.attachmentPath(sha)
	if err != nil {
		return ref, err
	}
	if _, err := os.Stat(path); errors.Is(err, os.ErrNotExist) {
		tmp := path + ".tmp"
		if err := os.WriteFile(tmp, data, 0o644); err != nil {
			return ref, err
		}
		if err := os.Rename(tmp, path); err != nil {
			return ref, err
		}
	}
	if db, err := s.db(); err == nil {
		_, _ = db.ExecContext(ctx, `
			INSERT INTO bot_room_attachments (sha256, size, media_type, filename, created_at)
			VALUES (?, ?, ?, ?, ?)
			ON CONFLICT(sha256) DO UPDATE SET media_type=excluded.media_type, filename=excluded.filename`,
			sha, ref.Size, mediaType, filename, iso(s.clock()))
	}
	return ref, nil
}

// AttachmentMeta returns the indexed media type and filename for a hash.
func (s *Store) AttachmentMeta(sha string) (mediaType, filename string, ok bool) {
	db, err := s.db()
	if err != nil {
		return "", "", false
	}
	err = db.QueryRow(`SELECT media_type, filename FROM bot_room_attachments WHERE sha256 = ?`, sha).Scan(&mediaType, &filename)
	return mediaType, filename, err == nil
}

// AttachmentHaveBytes reports bytes held per hash: full size when
// complete, partial length when a transfer is resumable, absent = none.
func (s *Store) AttachmentHaveBytes(sha string) int64 {
	path, err := s.attachmentPath(sha)
	if err != nil {
		return 0
	}
	if st, err := os.Stat(path); err == nil {
		return st.Size()
	}
	if st, err := os.Stat(path + ".part"); err == nil {
		return st.Size()
	}
	return 0
}

// HasAttachment reports a complete, hash-verified copy.
func (s *Store) HasAttachment(sha string, size int64) bool {
	path, err := s.attachmentPath(sha)
	if err != nil {
		return false
	}
	st, err := os.Stat(path)
	return err == nil && (size <= 0 || st.Size() == size)
}

// ReadAttachment returns verified bytes; a corrupt store file errors
// explicitly instead of handing bad bytes to a bot.
func (s *Store) ReadAttachment(sha string) ([]byte, error) {
	path, err := s.attachmentPath(sha)
	if err != nil {
		return nil, err
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	if got := Sha256Hex(data); got != sha {
		return nil, fmt.Errorf("attachment %s corrupt: stored bytes hash to %s", sha, got)
	}
	return data, nil
}

// WriteAttachmentChunk appends one chunk at its offset into the partial
// file. When the partial reaches total it is hash-verified and promoted;
// verification failure deletes the partial and errors explicitly.
func (s *Store) WriteAttachmentChunk(ctx context.Context, chunk AttachmentChunk, data []byte) (have int64, complete bool, err error) {
	path, err := s.attachmentPath(chunk.Sha256)
	if err != nil {
		return 0, false, err
	}
	if s.HasAttachment(chunk.Sha256, chunk.Total) {
		return chunk.Total, true, nil
	}
	part := path + ".part"
	f, err := os.OpenFile(part, os.O_CREATE|os.O_WRONLY, 0o644)
	if err != nil {
		return 0, false, err
	}
	if _, err := f.WriteAt(data, chunk.Offset); err != nil {
		f.Close()
		return 0, false, err
	}
	if err := f.Close(); err != nil {
		return 0, false, err
	}
	st, err := os.Stat(part)
	if err != nil {
		return 0, false, err
	}
	have = st.Size()
	if have < chunk.Total {
		return have, false, nil
	}
	if have > chunk.Total {
		_ = os.Remove(part)
		return 0, false, fmt.Errorf("attachment %s oversized: %d > %d", chunk.Sha256, have, chunk.Total)
	}
	raw, err := os.ReadFile(part)
	if err != nil {
		return have, false, err
	}
	if got := Sha256Hex(raw); got != chunk.Sha256 {
		_ = os.Remove(part)
		return 0, false, fmt.Errorf("attachment hash mismatch: want %s got %s", chunk.Sha256, got)
	}
	if err := os.Rename(part, path); err != nil {
		return have, false, err
	}
	if db, err := s.db(); err == nil {
		_, _ = db.ExecContext(ctx, `
			INSERT INTO bot_room_attachments (sha256, size, media_type, filename, created_at)
			VALUES (?, ?, ?, ?, ?) ON CONFLICT(sha256) DO NOTHING`,
			chunk.Sha256, chunk.Total, chunk.MediaType, chunk.Filename, iso(s.clock()))
	}
	return have, true, nil
}
