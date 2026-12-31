package turns

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/yetone/alma/server-go/ai/openaicompat"
	"github.com/yetone/alma/server-go/ai/provider"
	"github.com/yetone/alma/server-go/ai/providerutils"
	"github.com/yetone/alma/server-go/internal/nodebridge"
)

func startHungTurn(t *testing.T, streamTimeoutMs int) (*Runner, *fakeBridge, <-chan struct{}, <-chan struct{}) {
	t.Helper()
	started := make(chan struct{})
	canceled := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Read the request body as a real server does, then stay silent
		// before the first byte of the response.
		io.Copy(io.Discard, r.Body)
		close(started)
		<-r.Context().Done()
		close(canceled)
	}))
	t.Cleanup(srv.Close)
	b, th := newFakeBridge(), &fakeThreads{}
	r := &Runner{Bridge: b, Threads: th, DB: func() *sqlDB { return nil }, Fetch: srv.Client().Do}
	r.Model = func(p *nodebridge.TurnPrepareResponse, fetch providerutils.FetchFunc) (provider.LanguageModel, error) {
		return openaicompat.New(openaicompat.Settings{Name: "test", BaseURL: srv.URL, Fetch: fetch}).ChatModel("m"), nil
	}
	p := map[string]any{
		"kind": "go", "turnId": "turn1", "threadId": "t1", "messageStorageId": "t1--ui1", "uiMessageId": "ui1",
		"providerId": "p1", "modelId": "m", "systemPrompt": "be brief",
		"modelMessages":   []any{map[string]any{"role": "user", "content": "hi"}},
		"streamTimeoutMs": streamTimeoutMs, "toolTimeoutMs": 5000,
	}
	raw, _ := json.Marshal(p)
	r.Run(raw)
	return r, b, started, canceled
}

// T-558: a user stop during a model request that has produced nothing yet
// must close the upstream connection (the request context is canceled) and
// settle the turn with a visible stopped assistant row.
func TestAbortCancelsUpstreamRequestAndWritesStoppedRow(t *testing.T) {
	r, b, started, canceled := startHungTurn(t, 60_000)
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("upstream request never started")
	}
	r.Abort("turn1")
	select {
	case <-canceled:
	case <-time.After(5 * time.Second):
		t.Fatal("upstream request was not canceled by Abort")
	}
	select {
	case fin := <-b.finish:
		if fin.Error == nil || fin.Error.Name != "AbortError" {
			t.Fatalf("finish error = %+v, want AbortError", fin.Error)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("turn did not finish after abort")
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	var stopped *nodebridge.TurnRowRequest
	for i := range b.rows {
		if b.rows[i].Op == nodebridge.RowStopped {
			stopped = &b.rows[i]
		}
	}
	if stopped == nil {
		t.Fatalf("no stopped row written; %d rows recorded", len(b.rows))
	}
	if !strings.Contains(string(stopped.Message), `"role":"assistant"`) {
		t.Fatalf("stopped row is not an assistant message: %s", stopped.Message)
	}
}

// T-558: a request that stalls before any output ends at the inactivity
// watchdog, cancels the upstream request, and reports the timeout.
func TestWatchdogTimeoutCancelsUpstreamHungRequest(t *testing.T) {
	_, b, started, canceled := startHungTurn(t, 250)
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("upstream request never started")
	}
	select {
	case fin := <-b.finish:
		if fin.Error == nil || fin.Error.Name != "StreamInactivityTimeoutError" {
			t.Fatalf("finish error = %+v, want StreamInactivityTimeoutError", fin.Error)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("turn did not finish at the watchdog")
	}
	select {
	case <-canceled:
	case <-time.After(5 * time.Second):
		t.Fatal("upstream request was not canceled by the watchdog")
	}
}
