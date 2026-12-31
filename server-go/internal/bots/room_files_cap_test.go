package bots

import "testing"

// T-480: a 126MB upgrade zip posted to the room rode into every lane
// turn inline and stacked on retries until the provider 413'd.
func TestRoomFilesCapsBigAttachments(t *testing.T) {
	big := map[string]any{"type": "file", "sha256": "fba248aa", "size": float64(126231105)}
	small := map[string]any{"type": "file", "sha256": "abc", "size": float64(318000)}
	lines := []RoomLine{
		{FileParts: []any{big, small}},
		{FileParts: []any{big, small}}, // retry re-reads the same history
	}
	files := roomFiles(lines)
	if len(files) != 1 {
		t.Fatalf("want only the small file once, got %d parts", len(files))
	}
	if got := files[0].(map[string]any)["sha256"]; got != "abc" {
		t.Fatalf("kept wrong part: %v", got)
	}
}
