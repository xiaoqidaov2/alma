package roomremote

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"
)

// TurnExecutor runs one local bot turn for a remote request. The context is
// cancelled when the lease TTL expires.
type TurnExecutor func(ctx context.Context, req TurnRequest) (TurnResult, error)

// TurnQueueConfig tunes the per-device remote turn scheduler.
type TurnQueueConfig struct {
	// LeaseTTL is how long one bot turn may hold its lock. A crashed or
	// hung turn loses the lock at TTL and queued work starts.
	LeaseTTL time.Duration
	// DedupTTL is how long completed request IDs are remembered.
	DedupTTL time.Duration
	Now      func() time.Time
	Execute  TurnExecutor
}

type queueSlot struct {
	active    *queueActive
	pending   map[string][]TurnRequest
	roomOrder []string
	waiters   map[string][]func(TurnResult)
	done      map[string]queueDone
}

type queueActive struct {
	req        TurnRequest
	ids        []string
	leaseUntil time.Time
	cancel     context.CancelFunc
}

type queueDone struct {
	res TurnResult
	at  time.Time
}

// TurnQueue serializes remote turns per bot on the target device, folds
// messages that arrive while the bot is busy into one next turn, and guards
// each execution with a lease TTL.
type TurnQueue struct {
	mu    sync.Mutex
	cfg   TurnQueueConfig
	slots map[string]*queueSlot
}

// NewTurnQueue creates a queue. Execute must be set.
func NewTurnQueue(cfg TurnQueueConfig) *TurnQueue {
	if cfg.LeaseTTL <= 0 {
		cfg.LeaseTTL = 10 * time.Minute
	}
	if cfg.DedupTTL <= 0 {
		cfg.DedupTTL = 10 * time.Minute
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	return &TurnQueue{cfg: cfg, slots: map[string]*queueSlot{}}
}

func (q *TurnQueue) clock() time.Time { return q.cfg.Now() }

func (q *TurnQueue) slotLocked(botID string) *queueSlot {
	s := q.slots[botID]
	if s == nil {
		s = &queueSlot{
			pending: map[string][]TurnRequest{},
			waiters: map[string][]func(TurnResult){},
			done:    map[string]queueDone{},
		}
		q.slots[botID] = s
	}
	return s
}

func (s *queueSlot) pruneDone(now time.Time, ttl time.Duration) {
	for id, d := range s.done {
		if now.Sub(d.at) > ttl {
			delete(s.done, id)
		}
	}
}

func (s *queueSlot) hasActiveID(id string) bool {
	if s.active == nil {
		return false
	}
	for _, x := range s.active.ids {
		if x == id {
			return true
		}
	}
	return false
}

func (s *queueSlot) hasPendingID(id string) bool {
	for _, reqs := range s.pending {
		for _, r := range reqs {
			if r.RequestID == id {
				return true
			}
		}
	}
	return false
}

// SubmitResult reports what Submit did with a request.
type SubmitResult string

const (
	SubmitStarted   SubmitResult = "started"
	SubmitQueued    SubmitResult = "queued"
	SubmitDuplicate SubmitResult = "duplicate"
)

// Submit adds a remote turn request. notify is called once with the result
// for this request ID (immediately with the cached result for a completed
// duplicate, or when the merged turn finishes). It never runs with the queue
// lock held.
func (q *TurnQueue) Submit(req TurnRequest, notify func(TurnResult)) (SubmitResult, error) {
	if strings.TrimSpace(req.RequestID) == "" {
		return "", errors.New("requestId is required")
	}
	if strings.TrimSpace(req.BotID) == "" {
		return "", errors.New("botId is required")
	}
	if q.cfg.Execute == nil {
		return "", errors.New("turn queue executor is not configured")
	}
	now := q.clock()
	q.mu.Lock()
	s := q.slotLocked(req.BotID)
	s.pruneDone(now, q.cfg.DedupTTL)
	if d, ok := s.done[req.RequestID]; ok {
		res := d.res
		q.mu.Unlock()
		if notify != nil {
			notify(res)
		}
		return SubmitDuplicate, nil
	}
	if s.hasActiveID(req.RequestID) || s.hasPendingID(req.RequestID) {
		if notify != nil {
			s.waiters[req.RequestID] = append(s.waiters[req.RequestID], notify)
		}
		q.mu.Unlock()
		return SubmitDuplicate, nil
	}
	if notify != nil {
		s.waiters[req.RequestID] = append(s.waiters[req.RequestID], notify)
	}
	if s.active == nil {
		req.Kind = KindRoomTurn
		req.V = ProtocolVersion
		active := &queueActive{req: req, ids: []string{req.RequestID}}
		s.active = active
		ttl := q.ttlFor(req)
		active.leaseUntil = now.Add(ttl)
		q.mu.Unlock()
		go q.run(req.BotID, s, active, ttl)
		return SubmitStarted, nil
	}
	roomKey := req.RoomID
	if roomKey == "" {
		roomKey = "_"
	}
	if _, ok := s.pending[roomKey]; !ok {
		s.roomOrder = append(s.roomOrder, roomKey)
	}
	s.pending[roomKey] = append(s.pending[roomKey], req)
	q.mu.Unlock()
	return SubmitQueued, nil
}

func (q *TurnQueue) ttlFor(req TurnRequest) time.Duration {
	if req.LeaseTTLMs > 0 {
		return time.Duration(req.LeaseTTLMs) * time.Millisecond
	}
	return q.cfg.LeaseTTL
}

func (q *TurnQueue) run(botID string, s *queueSlot, active *queueActive, ttl time.Duration) {
	ctx, cancel := context.WithTimeout(context.Background(), ttl)
	active.cancel = cancel
	defer cancel()

	type outcome struct {
		res TurnResult
		err error
	}
	ch := make(chan outcome, 1)
	req := active.req
	go func() {
		defer func() {
			if r := recover(); r != nil {
				ch <- outcome{err: fmt.Errorf("turn panic: %v", r)}
			}
		}()
		res, err := q.cfg.Execute(ctx, req)
		ch <- outcome{res: res, err: err}
	}()

	var res TurnResult
	select {
	case out := <-ch:
		res = out.res
		if out.err != nil {
			res.OK = false
			if res.Error == "" {
				res.Error = out.err.Error()
			}
		}
	case <-ctx.Done():
		res = TurnResult{OK: false, Error: "lease expired: " + ctx.Err().Error()}
	}
	res.V = ProtocolVersion
	res.Kind = KindRoomTurnResult
	q.finish(botID, s, active, res)
}

func (q *TurnQueue) finish(botID string, s *queueSlot, active *queueActive, res TurnResult) {
	type delivery struct {
		notify func(TurnResult)
		res    TurnResult
	}
	var deliveries []delivery
	now := q.clock()
	q.mu.Lock()
	for _, id := range active.ids {
		one := res
		one.RequestID = id
		if s.done == nil {
			s.done = map[string]queueDone{}
		}
		s.done[id] = queueDone{res: one, at: now}
		for _, fn := range s.waiters[id] {
			deliveries = append(deliveries, delivery{notify: fn, res: one})
		}
		delete(s.waiters, id)
	}
	if s.active == active {
		s.active = nil
	}
	// Start the next folded batch, if any. One bot runs one order at a time;
	// messages queued for the same room are folded into one turn.
	if len(s.roomOrder) > 0 {
		roomKey := s.roomOrder[0]
		s.roomOrder = s.roomOrder[1:]
		reqs := s.pending[roomKey]
		delete(s.pending, roomKey)
		if len(reqs) > 0 {
			merged := reqs[0]
			ids := make([]string, 0, len(reqs))
			var texts []string
			for _, r := range reqs {
				ids = append(ids, r.RequestID)
				if strings.TrimSpace(r.UserText) != "" {
					texts = append(texts, r.UserText)
				}
				if r.EphemeralContext != "" {
					merged.EphemeralContext = r.EphemeralContext
				}
				if len(r.Files) > 0 {
					merged.Files = append(append([]any{}, merged.Files...), r.Files...)
				}
				if r.FromDeviceID != "" {
					merged.FromDeviceID = r.FromDeviceID
				}
				if r.FromDeviceName != "" {
					merged.FromDeviceName = r.FromDeviceName
				}
				if r.LeaseTTLMs > 0 {
					merged.LeaseTTLMs = r.LeaseTTLMs
				}
			}
			if len(reqs) > 1 {
				merged.UserText = strings.Join(texts, "\n\n")
				merged.FoldedCount = len(reqs)
				merged.RequestID = reqs[0].RequestID
			}
			active2 := &queueActive{req: merged, ids: ids}
			ttl := q.ttlFor(merged)
			active2.leaseUntil = now.Add(ttl)
			s.active = active2
			q.mu.Unlock()
			for _, d := range deliveries {
				if d.notify != nil {
					d.notify(d.res)
				}
			}
			go q.run(botID, s, active2, ttl)
			return
		}
	}
	q.mu.Unlock()
	for _, d := range deliveries {
		if d.notify != nil {
			d.notify(d.res)
		}
	}
}

// Active reports whether botID currently holds a turn lease.
func (q *TurnQueue) Active(botID string) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	s := q.slots[botID]
	return s != nil && s.active != nil
}

// LeaseUntil returns the current lease deadline for botID, zero when idle.
func (q *TurnQueue) LeaseUntil(botID string) time.Time {
	q.mu.Lock()
	defer q.mu.Unlock()
	s := q.slots[botID]
	if s == nil || s.active == nil {
		return time.Time{}
	}
	return s.active.leaseUntil
}

// Pending returns how many requests are waiting behind the active turn.
func (q *TurnQueue) Pending(botID string) int {
	q.mu.Lock()
	defer q.mu.Unlock()
	s := q.slots[botID]
	if s == nil {
		return 0
	}
	n := 0
	for _, reqs := range s.pending {
		n += len(reqs)
	}
	return n
}
