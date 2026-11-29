package pgtaskqueue

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/barnowlsnest/go-asynctasklib/v2/pkg/taskqueue"
)

const (
	stressTasks       = 150
	stressWorkers     = 16
	stressMaxAttempts = 3
	stressVisibility  = 2 * time.Second
	stressSlowFor     = stressVisibility + 500*time.Millisecond
	stressTimeout     = 2 * time.Minute
)

// stressFails reports whether a task always fails, so it must end in the DLQ.
func stressFails(id uint64) bool { return id%5 == 0 }

// stressSlow reports whether a task outlives its first lease, so its first Ack
// must be rejected and the reaper must redeliver it.
func stressSlow(id uint64) bool { return id%7 == 0 && !stressFails(id) }

// leaseTracker records every live claim by its database deadline. A new claim
// of a task overlaps when an earlier holder has not started settling and its
// lease was still live at the database time the new lease was granted
// (deadline - visibility, as Claim sets deadline = now() + visibility).
type leaseTracker struct {
	mu         sync.Mutex
	running    map[string]taskqueue.Lease // token -> lease, until settling starts
	overlaps   []string
	acked      map[uint64]int
	lateAcks   map[uint64]int
	unexpected []error
}

func newLeaseTracker() *leaseTracker {
	return &leaseTracker{
		running:  make(map[string]taskqueue.Lease),
		acked:    make(map[uint64]int),
		lateAcks: make(map[uint64]int),
	}
}

func (t *leaseTracker) claimed(lease taskqueue.Lease) {
	t.mu.Lock()
	defer t.mu.Unlock()

	id := lease.Task().ID()
	granted := lease.Deadline().Add(-stressVisibility)
	for _, held := range t.running {
		if held.Task().ID() == id && held.Deadline().After(granted) {
			t.overlaps = append(t.overlaps, fmt.Sprintf(
				"task %d: claimed at %s while a lease lives until %s", id, granted, held.Deadline()))
		}
	}
	t.running[lease.Token()] = lease
}

func (t *leaseTracker) settling(token string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	delete(t.running, token)
}

func (t *leaseTracker) record(update func(*leaseTracker)) {
	t.mu.Lock()
	defer t.mu.Unlock()
	update(t)
}

// workerEvents hands the worker the lease behind its last Dequeue. OnClaim
// runs on the goroutine calling Dequeue, so each worker owns its own copy.
type workerEvents struct {
	taskqueue.NoopQueueEvents
	tracker *leaseTracker
	last    taskqueue.Lease
}

func (e *workerEvents) OnClaim(lease taskqueue.Lease) {
	e.tracker.claimed(lease)
	e.last = lease
}

// Many independent queues (as separate processes would run) share one table
// with their own reapers. Every task must end exactly once, acked or
// dead-lettered, no task may be held under two live leases, and a worker that
// outlives its lease must not be able to ack.
func (s *QueueIntegrationSuite) TestStressConcurrentWorkersAndReapers() {
	ctx, cancel := context.WithTimeout(s.base.ctx, stressTimeout)
	defer cancel()

	seed := s.base.newBackend()
	for id := uint64(1); id <= stressTasks; id++ {
		s.Require().NoError(seed.Enqueue(ctx, echoTask(id, id, taskqueue.PriorityNormal, "")))
	}

	tracker := newLeaseTracker()
	var wg sync.WaitGroup
	for range stressWorkers {
		events := &workerEvents{tracker: tracker}
		queue := s.newStressQueue(events)
		wg.Go(func() { s.stressWorker(ctx, queue, events) })
	}

	// The table is empty only once every task is acked or moved to the DLQ;
	// nothing in flight can then bring a row back.
	for s.taskRows() > 0 {
		select {
		case <-ctx.Done():
			s.FailNow("tasks left unsettled", "%d rows remain", s.taskRows())
		case <-time.After(100 * time.Millisecond):
		}
	}
	cancel()
	wg.Wait()

	s.Empty(tracker.unexpected, "unexpected errors")
	s.Empty(tracker.overlaps, "a task was held under two live leases")
	s.requireStressOutcome(tracker)
}

func (s *QueueIntegrationSuite) newStressQueue(events *workerEvents) *taskqueue.Queue {
	s.T().Helper()

	queue, err := taskqueue.New(s.base.ctx,
		taskqueue.WithBackend(s.base.newBackend()),
		taskqueue.WithDeadLetter(s.newDeadLetter()),
		taskqueue.WithMaxAttempts(stressMaxAttempts),
		taskqueue.WithVisibilityTimeout(stressVisibility),
		taskqueue.WithReapInterval(100*time.Millisecond),
		taskqueue.WithEvents(events),
	)
	s.Require().NoError(err)
	s.T().Cleanup(func() { s.NoError(queue.Close(context.Background())) })
	return queue
}

// stressWorker runs until ctx ends. Settling uses its own context, so stopping
// the run never turns a settle into a spurious cancellation error.
func (s *QueueIntegrationSuite) stressWorker(ctx context.Context, queue *taskqueue.Queue, events *workerEvents) {
	tracker := events.tracker
	for {
		claim, err := queue.Dequeue(ctx, 200*time.Millisecond)
		switch {
		case errors.Is(err, taskqueue.ErrQueueEmpty):
			continue
		case ctx.Err() != nil:
			return
		case err != nil:
			tracker.record(func(t *leaseTracker) { t.unexpected = append(t.unexpected, err) })
			continue
		}

		lease := events.last
		id := lease.Task().ID()
		settleCtx := context.WithoutCancel(ctx)

		if stressFails(id) {
			tracker.settling(lease.Token())
			if err := claim.Nack(settleCtx, errors.New("boom")); err != nil {
				tracker.record(func(t *leaseTracker) { t.unexpected = append(t.unexpected, fmt.Errorf("nack %d: %w", id, err)) })
			}
			continue
		}

		if stressSlow(id) && lease.Attempt() == 1 {
			time.Sleep(stressSlowFor)
		}
		tracker.settling(lease.Token())
		err = claim.Ack(settleCtx)
		tracker.record(func(t *leaseTracker) {
			switch {
			case err == nil:
				t.acked[id]++
			case errors.Is(err, taskqueue.ErrLeaseNotFound):
				t.lateAcks[id]++
			default:
				t.unexpected = append(t.unexpected, fmt.Errorf("ack %d: %w", id, err))
			}
		})
	}
}

func (s *QueueIntegrationSuite) requireStressOutcome(tracker *leaseTracker) {
	s.T().Helper()

	var wantDead []uint64
	for id := uint64(1); id <= stressTasks; id++ {
		switch {
		case stressFails(id):
			wantDead = append(wantDead, id)
			s.Zero(tracker.acked[id], "task %d must never be acked", id)
		case stressSlow(id):
			s.Equal(1, tracker.acked[id], "task %d acked count", id)
			s.Equal(1, tracker.lateAcks[id], "task %d must have exactly one rejected late ack", id)
		default:
			s.Equal(1, tracker.acked[id], "task %d acked count", id)
			s.Zero(tracker.lateAcks[id], "task %d had a rejected ack", id)
		}
	}

	dead, err := s.newDeadLetter().List(s.base.ctx, 0)
	s.Require().NoError(err)
	gotDead := make([]uint64, 0, len(dead))
	for _, d := range dead {
		gotDead = append(gotDead, d.Task.ID())
		s.Equal(stressMaxAttempts, d.Attempts, "task %d attempts", d.Task.ID())
		s.EqualError(d.Reason, "boom", "task %d reason", d.Task.ID())
	}
	slices.Sort(gotDead)
	s.Equal(wantDead, gotDead, "dead-lettered tasks")
}
