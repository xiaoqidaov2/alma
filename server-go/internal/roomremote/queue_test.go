package roomremote

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func waitResult(t *testing.T, ch <-chan TurnResult) TurnResult {
	t.Helper()
	select {
	case res := <-ch:
		return res
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for turn result")
		return TurnResult{}
	}
}

func TestTurnQueueSerializesAndFoldsBusyRequests(t *testing.T) {
	var mu sync.Mutex
	var calls []TurnRequest
	var active, maxActive atomic.Int32
	started := make(chan TurnRequest, 8)
	release := make(chan struct{})
	q := NewTurnQueue(TurnQueueConfig{
		LeaseTTL: time.Second,
		Execute: func(ctx context.Context, req TurnRequest) (TurnResult, error) {
			n := active.Add(1)
			defer active.Add(-1)
			for {
				m := maxActive.Load()
				if n <= m || maxActive.CompareAndSwap(m, n) {
					break
				}
			}
			mu.Lock()
			calls = append(calls, req)
			mu.Unlock()
			started <- req
			if len(calls) == 1 {
				select {
				case <-release:
				case <-ctx.Done():
					return TurnResult{}, ctx.Err()
				}
			}
			return TurnResult{OK: true, Text: "done:" + req.UserText}, nil
		},
	})
	done := make(chan TurnResult, 8)
	res1, err := q.Submit(TurnRequest{RequestID: "r1", RoomID: "room", BotID: "dev", UserText: "one"}, func(r TurnResult) { done <- r })
	if err != nil || res1 != SubmitStarted {
		t.Fatalf("submit 1 = %v, %v", res1, err)
	}
	<-started
	// Two more messages arrive while the bot is busy: they queue and fold.
	res2, err := q.Submit(TurnRequest{RequestID: "r2", RoomID: "room", BotID: "dev", UserText: "two"}, func(r TurnResult) { done <- r })
	if err != nil || res2 != SubmitQueued {
		t.Fatalf("submit 2 = %v, %v", res2, err)
	}
	res3, err := q.Submit(TurnRequest{RequestID: "r3", RoomID: "room", BotID: "dev", UserText: "three"}, func(r TurnResult) { done <- r })
	if err != nil || res3 != SubmitQueued {
		t.Fatalf("submit 3 = %v, %v", res3, err)
	}
	if !q.Active("dev") || q.Pending("dev") != 2 {
		t.Fatalf("active=%v pending=%d", q.Active("dev"), q.Pending("dev"))
	}
	close(release)
	got1 := waitResult(t, done)
	got2 := waitResult(t, done)
	got3 := waitResult(t, done)
	if !got1.OK || got1.RequestID != "r1" || got1.Text != "done:one" {
		t.Fatalf("result 1 = %+v", got1)
	}
	if !got2.OK || !got3.OK || got2.Text != "done:two\n\nthree" || got3.Text != got2.Text {
		t.Fatalf("folded results = %+v / %+v", got2, got3)
	}
	if got2.RequestID != "r2" || got3.RequestID != "r3" {
		t.Fatalf("folded request ids = %q / %q", got2.RequestID, got3.RequestID)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(calls) != 2 || calls[1].FoldedCount != 2 {
		t.Fatalf("calls = %+v", calls)
	}
	if maxActive.Load() != 1 {
		t.Fatalf("max concurrent = %d, want 1", maxActive.Load())
	}
}

func TestTurnQueueLeaseExpiryReleasesLock(t *testing.T) {
	var calls atomic.Int32
	q := NewTurnQueue(TurnQueueConfig{
		LeaseTTL: 60 * time.Millisecond,
		Execute: func(ctx context.Context, req TurnRequest) (TurnResult, error) {
			calls.Add(1)
			if req.RequestID == "slow" {
				<-ctx.Done()
				return TurnResult{}, ctx.Err()
			}
			return TurnResult{OK: true, Text: "after lease"}, nil
		},
	})
	done := make(chan TurnResult, 2)
	if _, err := q.Submit(TurnRequest{RequestID: "slow", RoomID: "room", BotID: "dev"}, func(r TurnResult) { done <- r }); err != nil {
		t.Fatal(err)
	}
	first := waitResult(t, done)
	if first.OK || !strings.Contains(first.Error, "lease expired") {
		t.Fatalf("first result = %+v", first)
	}
	if q.Active("dev") {
		t.Fatal("lease lock still held after expiry")
	}
	if _, err := q.Submit(TurnRequest{RequestID: "next", RoomID: "room", BotID: "dev"}, func(r TurnResult) { done <- r }); err != nil {
		t.Fatal(err)
	}
	second := waitResult(t, done)
	if !second.OK || second.Text != "after lease" {
		t.Fatalf("second result = %+v", second)
	}
	if calls.Load() != 2 {
		t.Fatalf("calls = %d", calls.Load())
	}
}

func TestTurnQueuePanicReleasesLock(t *testing.T) {
	q := NewTurnQueue(TurnQueueConfig{
		LeaseTTL: time.Second,
		Execute: func(ctx context.Context, req TurnRequest) (TurnResult, error) {
			if req.RequestID == "boom" {
				panic("bot crashed")
			}
			return TurnResult{OK: true, Text: "recovered"}, nil
		},
	})
	done := make(chan TurnResult, 2)
	if _, err := q.Submit(TurnRequest{RequestID: "boom", RoomID: "room", BotID: "dev"}, func(r TurnResult) { done <- r }); err != nil {
		t.Fatal(err)
	}
	first := waitResult(t, done)
	if first.OK || !strings.Contains(first.Error, "panic") {
		t.Fatalf("first = %+v", first)
	}
	if _, err := q.Submit(TurnRequest{RequestID: "ok", RoomID: "room", BotID: "dev"}, func(r TurnResult) { done <- r }); err != nil {
		t.Fatal(err)
	}
	second := waitResult(t, done)
	if !second.OK || second.Text != "recovered" {
		t.Fatalf("second = %+v", second)
	}
}

func TestTurnQueueDeduplicatesRequestID(t *testing.T) {
	var calls atomic.Int32
	release := make(chan struct{})
	q := NewTurnQueue(TurnQueueConfig{
		LeaseTTL: time.Second,
		Execute: func(ctx context.Context, req TurnRequest) (TurnResult, error) {
			calls.Add(1)
			<-release
			return TurnResult{OK: true, Text: "once"}, nil
		},
	})
	done := make(chan TurnResult, 4)
	notify := func(r TurnResult) { done <- r }
	if _, err := q.Submit(TurnRequest{RequestID: "same", RoomID: "room", BotID: "dev"}, notify); err != nil {
		t.Fatal(err)
	}
	// Duplicate while running: no second execution, both callers get the result.
	if state, err := q.Submit(TurnRequest{RequestID: "same", RoomID: "room", BotID: "dev"}, notify); err != nil || state != SubmitDuplicate {
		t.Fatalf("duplicate submit = %v, %v", state, err)
	}
	close(release)
	_ = waitResult(t, done)
	_ = waitResult(t, done)
	// Duplicate after completion returns the cached result without executing.
	if state, err := q.Submit(TurnRequest{RequestID: "same", RoomID: "room", BotID: "dev"}, notify); err != nil || state != SubmitDuplicate {
		t.Fatalf("cached submit = %v, %v", state, err)
	}
	cached := waitResult(t, done)
	if !cached.OK || cached.Text != "once" || cached.RequestID != "same" {
		t.Fatalf("cached = %+v", cached)
	}
	if calls.Load() != 1 {
		t.Fatalf("executions = %d, want 1", calls.Load())
	}
}

func TestTurnQueueDifferentRoomsRunSerially(t *testing.T) {
	var mu sync.Mutex
	var order []string
	release := make(chan struct{})
	q := NewTurnQueue(TurnQueueConfig{
		LeaseTTL: time.Second,
		Execute: func(ctx context.Context, req TurnRequest) (TurnResult, error) {
			mu.Lock()
			order = append(order, req.RoomID+":"+req.UserText)
			n := len(order)
			mu.Unlock()
			if n == 1 {
				<-release
			}
			return TurnResult{OK: true, Text: req.UserText}, nil
		},
	})
	done := make(chan TurnResult, 4)
	if _, err := q.Submit(TurnRequest{RequestID: "a1", RoomID: "A", BotID: "dev", UserText: "a"}, func(r TurnResult) { done <- r }); err != nil {
		t.Fatal(err)
	}
	if _, err := q.Submit(TurnRequest{RequestID: "b1", RoomID: "B", BotID: "dev", UserText: "b"}, func(r TurnResult) { done <- r }); err != nil {
		t.Fatal(err)
	}
	close(release)
	_ = waitResult(t, done)
	_ = waitResult(t, done)
	mu.Lock()
	defer mu.Unlock()
	if len(order) != 2 || order[0] != "A:a" || order[1] != "B:b" {
		t.Fatalf("order = %v", order)
	}
}

func TestEncodePeerRejectsOversizedPayload(t *testing.T) {
	big := strings.Repeat("x", MaxPeerPayload+1)
	if _, err := EncodePeer(TurnRequest{Kind: KindRoomTurn, UserText: big}); !errors.Is(err, ErrPeerPayloadTooLarge) {
		t.Fatalf("EncodePeer err = %v", err)
	}
}
