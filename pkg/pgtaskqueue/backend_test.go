package pgtaskqueue

import (
	"context"
	"errors"
	"math"
	"strings"
	"sync"
	"time"

	"github.com/barnowlsnest/go-asynctasklib/v2/pkg/taskqueue"
	"github.com/doug-martin/goqu/v9"
	"github.com/jackc/pgx/v5/pgconn"
)

func (s *BackendSuite) claimIDs(backend *Backend, count int) []uint64 {
	s.T().Helper()

	ids := make([]uint64, 0, count)
	for range count {
		lease, err := backend.Claim(s.ctx, testVisibility)
		s.Require().NoError(err)
		ids = append(ids, lease.Task().ID())
	}
	return ids
}

func (s *BackendSuite) TestEnqueueClaimAck() {
	backend := s.newBackend()
	s.Require().NoError(backend.Enqueue(s.ctx, echoTask(7, 3, taskqueue.PriorityHigh, "hello")))

	n, err := backend.Len(s.ctx)
	s.Require().NoError(err)
	s.Equal(1, n)

	before := time.Now()
	lease, err := backend.Claim(s.ctx, testVisibility)
	s.Require().NoError(err)
	s.NotEmpty(lease.Token())
	s.Equal(1, lease.Attempt())
	s.WithinDuration(before.Add(testVisibility), lease.Deadline(), 10*time.Second)

	task, ok := lease.Task().(DurableTask)
	s.Require().True(ok, "claimed task must stay durable so DLQ/Redrive can re-enqueue it")
	s.Equal(uint64(7), task.ID())
	s.Equal(uint64(3), task.Seq())
	s.Equal(taskqueue.PriorityHigh, task.Priority())
	s.Equal(testType, task.Type())
	s.Equal([]byte("hello"), task.Payload())

	n, err = backend.Len(s.ctx)
	s.Require().NoError(err)
	s.Zero(n, "leased task is no longer ready")

	s.Require().NoError(backend.Ack(s.ctx, lease.Token()))
	s.ErrorIs(backend.Ack(s.ctx, lease.Token()), taskqueue.ErrLeaseNotFound)

	_, err = backend.Claim(s.ctx, testVisibility)
	s.ErrorIs(err, taskqueue.ErrQueueEmpty)
}

func (s *BackendSuite) TestClaimOrderingPriorityAndFIFO() {
	cases := []struct {
		name    string
		mode    taskqueue.Mode
		enqueue []*BytesTask
		want    []uint64
	}{
		{
			name: "priority high first then fifo within equal priority",
			mode: taskqueue.ModePriority,
			enqueue: []*BytesTask{
				echoTask(1, 1, taskqueue.PriorityLow, ""),
				echoTask(2, 2, taskqueue.PriorityHigh, ""),
				echoTask(3, 3, taskqueue.PriorityHigh, ""),
				echoTask(4, 4, taskqueue.PrioritySuper, ""),
			},
			want: []uint64{4, 2, 3, 1},
		},
		{
			name: "fifo ignores priority and orders by seq",
			mode: taskqueue.ModeFIFO,
			enqueue: []*BytesTask{
				echoTask(1, 1, taskqueue.PrioritySuper, ""),
				echoTask(2, 2, taskqueue.PriorityLow, ""),
				echoTask(3, 3, taskqueue.PriorityHigh, ""),
			},
			want: []uint64{1, 2, 3},
		},
	}

	for _, tc := range cases {
		s.Run(tc.name, func() {
			s.SetupTest() // fresh queue per case
			backend := s.newBackend(WithMode(tc.mode))
			for _, task := range tc.enqueue {
				s.Require().NoError(backend.Enqueue(s.ctx, task))
			}
			s.Equal(tc.want, s.claimIDs(backend, len(tc.want)))
		})
	}
}

func (s *BackendSuite) TestNackRequeuePreservesAttempt() {
	backend := s.newBackend()
	s.Require().NoError(backend.Enqueue(s.ctx, echoTask(1, 1, taskqueue.PriorityNormal, "x")))

	first, err := backend.Claim(s.ctx, testVisibility)
	s.Require().NoError(err)
	s.Equal(1, first.Attempt())

	s.Require().NoError(backend.Nack(s.ctx, first.Token(), true))
	s.ErrorIs(backend.Nack(s.ctx, first.Token(), true), taskqueue.ErrLeaseNotFound)

	n, err := backend.Len(s.ctx)
	s.Require().NoError(err)
	s.Equal(1, n)

	second, err := backend.Claim(s.ctx, testVisibility)
	s.Require().NoError(err)
	s.Equal(2, second.Attempt())
	s.NotEqual(first.Token(), second.Token())
	s.Equal([]byte("x"), second.Task().(DurableTask).Payload())
}

func (s *BackendSuite) TestNackDropRemovesTask() {
	backend := s.newBackend()
	s.Require().NoError(backend.Enqueue(s.ctx, echoTask(1, 1, taskqueue.PriorityNormal, "")))

	lease, err := backend.Claim(s.ctx, testVisibility)
	s.Require().NoError(err)
	s.Require().NoError(backend.Nack(s.ctx, lease.Token(), false))

	n, err := backend.Len(s.ctx)
	s.Require().NoError(err)
	s.Zero(n)
	_, err = backend.Claim(s.ctx, testVisibility)
	s.ErrorIs(err, taskqueue.ErrQueueEmpty)
	s.ErrorIs(backend.Ack(s.ctx, lease.Token()), taskqueue.ErrLeaseNotFound)
}

func (s *BackendSuite) TestReapExpiredDoesNotMutateThenNackRequeues() {
	backend := s.newBackend()
	s.Require().NoError(backend.Enqueue(s.ctx, echoTask(1, 1, taskqueue.PriorityNormal, "late")))

	lease, err := backend.Claim(s.ctx, 50*time.Millisecond)
	s.Require().NoError(err)

	// Not expired yet from the DB clock's point of view is racy by design, so
	// only assert after the visibility window has certainly elapsed.
	s.Eventually(func() bool {
		expired, reapErr := backend.ReapExpired(s.ctx, time.Now())
		return reapErr == nil && len(expired) == 1
	}, 5*time.Second, 25*time.Millisecond)

	for range 2 {
		expired, err := backend.ReapExpired(s.ctx, time.Now())
		s.Require().NoError(err)
		s.Require().Len(expired, 1, "reaping must not mutate the lease")
		s.Equal(lease.Token(), expired[0].Token())
		s.Equal(1, expired[0].Attempt())
		s.Equal(uint64(1), expired[0].Task().ID())
		s.Equal([]byte("late"), expired[0].Task().(DurableTask).Payload())
	}

	n, err := backend.Len(s.ctx)
	s.Require().NoError(err)
	s.Zero(n, "expired but unreleased lease is not ready")

	s.Require().NoError(backend.Nack(s.ctx, lease.Token(), true))

	expired, err := backend.ReapExpired(s.ctx, time.Now())
	s.Require().NoError(err)
	s.Empty(expired)

	n, err = backend.Len(s.ctx)
	s.Require().NoError(err)
	s.Equal(1, n)

	again, err := backend.Claim(s.ctx, testVisibility)
	s.Require().NoError(err)
	s.Equal(2, again.Attempt())
}

// A late Ack must not delete an expired lease: the row stays for the reaper,
// which can still settle it through Nack.
func (s *BackendSuite) TestAckRejectsExpiredLease() {
	backend := s.newBackend()
	s.Require().NoError(backend.Enqueue(s.ctx, echoTask(1, 1, taskqueue.PriorityNormal, "")))

	lease, err := backend.Claim(s.ctx, 50*time.Millisecond)
	s.Require().NoError(err)
	s.Require().Eventually(func() bool {
		expired, reapErr := backend.ReapExpired(s.ctx, time.Now())
		return reapErr == nil && len(expired) == 1
	}, 5*time.Second, 25*time.Millisecond)

	s.ErrorIs(backend.Ack(s.ctx, lease.Token()), taskqueue.ErrLeaseNotFound)
	byToken := goqu.C(colLeaseToken).Eq(lease.Token())
	s.Equal(1, s.countRows(backend.table, byToken), "expired row must stay for the reaper")

	s.Require().NoError(backend.Nack(s.ctx, lease.Token(), false), "the reaper settles expired leases via Nack")
	s.Zero(s.countRows(backend.table, byToken))
}

func (s *BackendSuite) TestReapExpiredIgnoresLiveLeases() {
	backend := s.newBackend()
	s.Require().NoError(backend.Enqueue(s.ctx, echoTask(1, 1, taskqueue.PriorityNormal, "")))
	_, err := backend.Claim(s.ctx, testVisibility)
	s.Require().NoError(err)

	expired, err := backend.ReapExpired(s.ctx, time.Now())
	s.Require().NoError(err)
	s.Empty(expired)
}

// A non-positive visibility would lease a task that is already expired, so
// Claim must reject it before any row is leased.
func (s *BackendSuite) TestClaimRejectsNonPositiveVisibility() {
	backend := s.newBackend()
	s.Require().NoError(backend.Enqueue(s.ctx, echoTask(1, 1, taskqueue.PriorityNormal, "")))

	for _, visibility := range []time.Duration{0, -time.Second} {
		lease, err := backend.Claim(s.ctx, visibility)
		s.Error(err, "visibility %s", visibility)
		s.Nil(lease)
	}

	n, err := backend.Len(s.ctx)
	s.Require().NoError(err)
	s.Equal(1, n, "the task must stay ready")
}

func (s *BackendSuite) TestClaimEmpty() {
	backend := s.newBackend()

	_, err := backend.Claim(s.ctx, testVisibility)
	s.ErrorIs(err, taskqueue.ErrQueueEmpty)
}

func (s *BackendSuite) TestEnqueueRejectsValuesAboveBigint() {
	backend := s.newBackend()
	huge := uint64(math.MaxInt64) + 1

	for name, task := range map[string]*BytesTask{
		"id":       {id: huge, seq: 1, typeName: testType},
		"seq":      {id: 1, seq: huge, typeName: testType},
		"priority": {id: 1, seq: 1, priority: taskqueue.Priority(huge), typeName: testType},
	} {
		s.Run(name, func() {
			s.ErrorContains(backend.Enqueue(s.ctx, task), "greater than maximum value")
		})
	}
	n, err := backend.Len(s.ctx)
	s.Require().NoError(err)
	s.Zero(n)
}

// One sweep returns at most reapBatchSize leases, oldest deadline first; the
// rest stay for the next sweep.
func (s *BackendSuite) TestReapExpiredIsBatched() {
	backend := s.newBackend()
	for i := uint64(1); i <= reapBatchSize+1; i++ {
		s.Require().NoError(backend.Enqueue(s.ctx, echoTask(i, i, taskqueue.PriorityNormal, "")))
	}
	for range reapBatchSize + 1 {
		_, err := backend.Claim(s.ctx, 50*time.Millisecond)
		s.Require().NoError(err)
	}

	var expired []taskqueue.Lease
	s.Require().Eventually(func() bool {
		var err error
		expired, err = backend.ReapExpired(s.ctx, time.Now())
		return err == nil && len(expired) == reapBatchSize
	}, 5*time.Second, 25*time.Millisecond)

	for _, l := range expired {
		s.NotEqual(uint64(reapBatchSize+1), l.Task().ID(), "the last-claimed lease must wait for the next sweep")
		s.Require().NoError(backend.Nack(s.ctx, l.Token(), false)) // as the reaper settles them
	}

	s.Require().Eventually(func() bool {
		var err error
		expired, err = backend.ReapExpired(s.ctx, time.Now())
		return err == nil && len(expired) == 1
	}, 5*time.Second, 25*time.Millisecond, "the next sweep must return the lease left over")
	s.Equal(uint64(reapBatchSize+1), expired[0].Task().ID())
}

// Leases whose settle keeps failing keep their deadline. They must not fill
// every sweep and hide leases that expire later: sweeps page past them and,
// after the last page, start again from the oldest.
func (s *BackendSuite) TestReapExpiredPagesPastUnsettledLeases() {
	backend := s.newBackend()
	for i := uint64(1); i <= reapBatchSize+1; i++ {
		s.Require().NoError(backend.Enqueue(s.ctx, echoTask(i, i, taskqueue.PriorityNormal, "")))
	}
	for range reapBatchSize {
		_, err := backend.Claim(s.ctx, 50*time.Millisecond)
		s.Require().NoError(err)
	}
	late, err := backend.Claim(s.ctx, 500*time.Millisecond)
	s.Require().NoError(err)
	lateID := late.Task().ID()
	s.Require().Equal(uint64(reapBatchSize+1), lateID)

	s.Require().Eventually(func() bool {
		return s.countRows(backend.table, goqu.C(colQueueName).Eq(s.queueName),
			goqu.C(colLeaseDeadline).Lte(goqu.L("now()"))) == reapBatchSize+1
	}, 5*time.Second, 25*time.Millisecond, "every lease must expire")

	// None of the expired leases is settled between sweeps.
	first, err := backend.ReapExpired(s.ctx, time.Now())
	s.Require().NoError(err)
	s.Require().Len(first, reapBatchSize)
	for _, l := range first {
		s.Require().NotEqual(lateID, l.Task().ID(), "the latest deadline must not be in the first page")
	}

	second, err := backend.ReapExpired(s.ctx, time.Now())
	s.Require().NoError(err)
	s.Require().Len(second, 1, "the second sweep must page past the unsettled leases")
	s.Equal(lateID, second[0].Task().ID())

	third, err := backend.ReapExpired(s.ctx, time.Now())
	s.Require().NoError(err)
	s.Require().Len(third, reapBatchSize, "after the last page the sweep starts again from the oldest")
	s.Equal(first[0].Task().ID(), third[0].Task().ID())
}

// zeroIDCodec ignores the stored id and rebuilds every task with ID 0.
type zeroIDCodec struct{}

func (zeroIDCodec) Type() string { return testType }

func (zeroIDCodec) Unmarshal(_, seq uint64, priority taskqueue.Priority, payload []byte) (DurableTask, error) {
	return &BytesTask{seq: seq, priority: priority, typeName: testType, payload: payload}, nil
}

// The sweep must page by the stored row, not by the id a codec puts on the
// decoded task.
func (s *BackendSuite) TestReapExpiredPagesByStoredIDNotDecodedID() {
	zeroIDs := NewRegistry()
	s.Require().NoError(zeroIDs.Register(zeroIDCodec{}))
	backend, err := NewBackend(s.pool, testSchema, WithQueueName(s.queueName), WithRegistry(zeroIDs))
	s.Require().NoError(err)
	for i := uint64(1); i <= reapBatchSize+1; i++ {
		s.Require().NoError(backend.Enqueue(s.ctx, echoTask(i, i, taskqueue.PriorityNormal, "")))
	}
	for range reapBatchSize {
		_, err := backend.Claim(s.ctx, 50*time.Millisecond)
		s.Require().NoError(err)
	}
	late, err := backend.Claim(s.ctx, 500*time.Millisecond)
	s.Require().NoError(err)

	s.Require().Eventually(func() bool {
		return s.countRows(backend.table, goqu.C(colQueueName).Eq(s.queueName),
			goqu.C(colLeaseDeadline).Lte(goqu.L("now()"))) == reapBatchSize+1
	}, 5*time.Second, 25*time.Millisecond, "every lease must expire")

	first, err := backend.ReapExpired(s.ctx, time.Now())
	s.Require().NoError(err)
	s.Require().Len(first, reapBatchSize)

	second, err := backend.ReapExpired(s.ctx, time.Now())
	s.Require().NoError(err)
	s.Require().Len(second, 1, "the second sweep must hold only the lease after the first page")
	s.Equal(late.Token(), second[0].Token())
}

// failingCodec decodes nothing: every Unmarshal fails with errCorruptPayload.
type failingCodec struct{ typeName string }

var errCorruptPayload = errors.New("corrupt payload")

func (c failingCodec) Type() string { return c.typeName }

func (c failingCodec) Unmarshal(uint64, uint64, taskqueue.Priority, []byte) (DurableTask, error) {
	return nil, errCorruptPayload
}

// A registered codec that fails to decode is handled like a missing one: the
// claim returns the raw envelope, and its Do keeps both errors in the chain.
func (s *BackendSuite) TestClaimCodecFailureReturnsEnvelope() {
	broken := NewRegistry()
	s.Require().NoError(broken.Register(failingCodec{typeName: "broken"}))
	backend, err := NewBackend(s.pool, testSchema, WithQueueName(s.queueName), WithRegistry(broken))
	s.Require().NoError(err)
	s.Require().NoError(backend.Enqueue(s.ctx, &BytesTask{id: 1, seq: 1, typeName: "broken", payload: []byte("raw")}))

	lease, err := backend.Claim(s.ctx, testVisibility)

	s.Require().NoError(err)
	raw, ok := lease.Task().(DurableTask)
	s.Require().True(ok)
	s.Equal("broken", raw.Type())
	s.Equal([]byte("raw"), raw.Payload())
	doErr := raw.Do(s.ctx)
	s.ErrorIs(doErr, ErrUnknownType)
	s.ErrorIs(doErr, errCorruptPayload)
}

func (s *BackendSuite) TestDuplicateID() {
	backend := s.newBackend()
	s.Require().NoError(backend.Enqueue(s.ctx, echoTask(1, 1, taskqueue.PriorityNormal, "a")))

	err := backend.Enqueue(s.ctx, echoTask(1, 2, taskqueue.PriorityNormal, "b"))

	s.Require().Error(err)
	s.Contains(err.Error(), "duplicate")
	var pgErr *pgconn.PgError
	s.Require().True(errors.As(err, &pgErr), "unique violation must stay in the error chain")
	s.Equal("23505", pgErr.Code)

	n, err := backend.Len(s.ctx)
	s.Require().NoError(err)
	s.Equal(1, n)
}

// Claiming a row with no registered codec must not fail the call: it returns
// a lease on the raw envelope, whose Do fails with ErrUnknownType.
func (s *BackendSuite) TestClaimUnknownTypeReturnsEnvelope() {
	onlyEcho := NewRegistry()
	s.Require().NoError(onlyEcho.Register(bytesCodec{typeName: testType}))
	backend, err := NewBackend(s.pool, testSchema, WithQueueName(s.queueName), WithRegistry(onlyEcho))
	s.Require().NoError(err)

	ghost := &BytesTask{
		id: 1, seq: 4, priority: taskqueue.PriorityHigh, typeName: "ghost", payload: []byte("raw-bytes"),
	}
	s.Require().NoError(backend.Enqueue(s.ctx, ghost))

	lease, err := backend.Claim(s.ctx, testVisibility)

	s.Require().NoError(err)
	s.Require().NotNil(lease)
	s.NotEmpty(lease.Token())
	s.Equal(1, lease.Attempt())
	raw, ok := lease.Task().(DurableTask)
	s.Require().True(ok, "envelope must be a DurableTask so the DLQ can store it")
	s.Equal(uint64(1), raw.ID())
	s.Equal(uint64(4), raw.Seq())
	s.Equal(taskqueue.PriorityHigh, raw.Priority())
	s.Equal("ghost", raw.Type())
	s.Equal([]byte("raw-bytes"), raw.Payload())
	s.ErrorIs(raw.Do(s.ctx), ErrUnknownType)
	s.Equal(1, s.leasedRows(testSchema, s.queueName), "row must stay leased until acked or nacked")
	n, err := backend.Len(s.ctx)
	s.Require().NoError(err)
	s.Zero(n)
}

// An undecodable expired row must not poison the whole reap: it comes back as
// a raw envelope next to the decodable expired leases.
func (s *BackendSuite) TestReapExpiredReturnsEnvelopeForUnknownType() {
	onlyEcho := NewRegistry()
	s.Require().NoError(onlyEcho.Register(bytesCodec{typeName: testType}))
	backend, err := NewBackend(s.pool, testSchema, WithQueueName(s.queueName), WithRegistry(onlyEcho))
	s.Require().NoError(err)

	ghost := &BytesTask{
		id: 1, seq: 1, priority: taskqueue.PriorityHigh, typeName: "ghost", payload: []byte("raw-bytes"),
	}
	s.Require().NoError(backend.Enqueue(s.ctx, ghost))
	s.Require().NoError(backend.Enqueue(s.ctx, echoTask(2, 2, taskqueue.PriorityNormal, "known")))

	_, err = backend.Claim(s.ctx, 50*time.Millisecond) // ghost first (higher priority); worker "crashes"
	s.Require().NoError(err)
	known, err := backend.Claim(s.ctx, 50*time.Millisecond)
	s.Require().NoError(err)

	var expired []taskqueue.Lease
	s.Require().Eventually(func() bool {
		var reapErr error
		expired, reapErr = backend.ReapExpired(s.ctx, time.Now())
		return reapErr == nil && len(expired) == 2
	}, 5*time.Second, 25*time.Millisecond, "an undecodable row must not abort the reap")

	byID := map[uint64]taskqueue.Lease{}
	for _, l := range expired {
		byID[l.Task().ID()] = l
	}
	s.Require().Contains(byID, uint64(1))
	s.Require().Contains(byID, uint64(2))

	okLease := byID[2]
	s.Equal(known.Token(), okLease.Token())
	s.NoError(okLease.Task().Do(s.ctx), "known type hydrates through its codec")
	s.Equal(testType, okLease.Task().(DurableTask).Type())
	s.Equal([]byte("known"), okLease.Task().(DurableTask).Payload())

	rawLease := byID[1]
	s.Equal(1, rawLease.Attempt())
	raw, ok := rawLease.Task().(DurableTask)
	s.Require().True(ok, "envelope must be a DurableTask so the DLQ can store it")
	s.Equal(uint64(1), raw.ID())
	s.Equal(uint64(1), raw.Seq())
	s.Equal(taskqueue.PriorityHigh, raw.Priority())
	s.Equal("ghost", raw.Type())
	s.Equal([]byte("raw-bytes"), raw.Payload())
	s.ErrorIs(raw.Do(s.ctx), ErrUnknownType)

	s.Equal(2, s.leasedRows(testSchema, s.queueName), "reaping must not mutate rows")
}

func (s *BackendSuite) TestEmptySchemaRejected() {
	_, err := NewBackend(s.pool, "", WithRegistry(s.registry))

	s.ErrorIs(err, ErrEmptySchema)
}

func (s *BackendSuite) TestNewBackendRequiresRegistry() {
	_, err := NewBackend(s.pool, testSchema)
	s.Require().Error(err)

	_, err = NewBackend(s.pool, testSchema, WithRegistry(nil))
	s.Require().Error(err)

	_, err = NewBackend(nil, testSchema, WithRegistry(s.registry))
	s.Require().Error(err)

	_, err = NewBackend(s.pool, testSchema, WithRegistry(s.registry), WithQueueName(""))
	s.Require().Error(err)
}

func (s *BackendSuite) TestEnqueueRejectsNilAndNonDurable() {
	backend := s.newBackend()

	s.ErrorIs(backend.Enqueue(s.ctx, nil), taskqueue.ErrTaskNil)
	s.ErrorIs(backend.Enqueue(s.ctx, (*BytesTask)(nil)), taskqueue.ErrTaskNil)
	s.ErrorIs(backend.Enqueue(s.ctx, plainTask{}), ErrNotDurable)

	n, err := backend.Len(s.ctx)
	s.Require().NoError(err)
	s.Zero(n)
}

func (s *BackendSuite) TestCanceledContext() {
	backend := s.newBackend()
	ctx, cancel := context.WithCancel(s.ctx)
	cancel()

	s.ErrorIs(backend.Enqueue(ctx, echoTask(1, 1, taskqueue.PriorityNormal, "")), context.Canceled)
	_, err := backend.Claim(ctx, testVisibility)
	s.ErrorIs(err, context.Canceled)
}

func (s *BackendSuite) TestNackIgnoresCanceledContext() {
	backend := s.newBackend()
	s.Require().NoError(backend.Enqueue(s.ctx, echoTask(1, 1, taskqueue.PriorityNormal, "")))
	lease, err := backend.Claim(s.ctx, testVisibility)
	s.Require().NoError(err)

	ctx, cancel := context.WithCancel(s.ctx)
	cancel()
	s.Require().NoError(backend.Nack(ctx, lease.Token(), true), "a canceled stream still releases its claim")

	n, err := backend.Len(s.ctx)
	s.Require().NoError(err)
	s.Equal(1, n, "the task is claimable again right away")
}

func (s *BackendSuite) TestSchemaIsolation() {
	const otherSchema = "tq_backend_other"
	s.Require().NoError(s.rollOut(otherSchema))

	a := s.newBackend()
	b, err := NewBackend(s.pool, otherSchema, WithQueueName(s.queueName), WithRegistry(s.registry))
	s.Require().NoError(err)

	s.Require().NoError(a.Enqueue(s.ctx, echoTask(1, 1, taskqueue.PriorityNormal, "tenant-a")))

	_, err = b.Claim(s.ctx, testVisibility)
	s.ErrorIs(err, taskqueue.ErrQueueEmpty)
	n, err := b.Len(s.ctx)
	s.Require().NoError(err)
	s.Zero(n)

	lease, err := a.Claim(s.ctx, testVisibility)
	s.Require().NoError(err)
	s.Equal([]byte("tenant-a"), lease.Task().(DurableTask).Payload())
}

// A mixed-case schema must keep its case through both migrations and runtime
// queries, or the two would target different schemas.
func (s *BackendSuite) TestMixedCaseSchema() {
	const mixedSchema = "TqBackend_Mixed"
	s.Require().NoError(s.rollOut(mixedSchema))

	backend, err := NewBackend(s.pool, mixedSchema, WithQueueName(s.queueName), WithRegistry(s.registry))
	s.Require().NoError(err)
	s.Require().NoError(backend.Enqueue(s.ctx, echoTask(1, 1, taskqueue.PriorityNormal, "mixed")))

	lease, err := backend.Claim(s.ctx, testVisibility)
	s.Require().NoError(err)
	s.Equal([]byte("mixed"), lease.Task().(DurableTask).Payload())
	s.Require().NoError(backend.Ack(s.ctx, lease.Token()))
}

func (s *BackendSuite) TestQueuesAreScopedByName() {
	one := s.newBackend()
	otherName := s.queueName + "_other"
	two, err := NewBackend(s.pool, testSchema, WithQueueName(otherName), WithRegistry(s.registry))
	s.Require().NoError(err)

	s.Require().NoError(one.Enqueue(s.ctx, echoTask(1, 1, taskqueue.PriorityNormal, "")))
	s.Require().NoError(two.Enqueue(s.ctx, echoTask(1, 1, taskqueue.PriorityNormal, "")), "same id in another queue is fine")

	s.Equal([]uint64{1}, s.claimIDs(one, 1))
	_, err = one.Claim(s.ctx, testVisibility)
	s.ErrorIs(err, taskqueue.ErrQueueEmpty)
}

// plainTask is a taskqueue.Task that cannot be persisted.
type plainTask struct{}

func (plainTask) Do(context.Context) error     { return nil }
func (plainTask) ID() uint64                   { return 1 }
func (plainTask) Seq() uint64                  { return 1 }
func (plainTask) Priority() taskqueue.Priority { return taskqueue.PriorityNormal }

// The claim must pick its row with a scalar subquery ("id" = (SELECT ...)).
// An IN (...) semi-join may rescan the subquery, and SKIP LOCKED would then
// lock and lease a second row that no caller receives.
func (s *BackendSuite) TestClaimSQLUsesScalarSubquery() {
	for _, mode := range []taskqueue.Mode{taskqueue.ModePriority, taskqueue.ModeFIFO} {
		backend := s.newBackend(WithMode(mode))

		sql, args, err := backend.claimSQL("token", testVisibility)

		s.Require().NoError(err)
		s.Contains(sql, `"id" = (SELECT "id" FROM`, "mode %d", mode)
		s.NotContains(sql, " IN (", "mode %d", mode)
		s.Contains(sql, "FOR UPDATE SKIP LOCKED", "mode %d", mode)

		// Postgres must plan the subquery as an InitPlan, which it evaluates
		// exactly once per statement. EXPLAIN without ANALYZE runs nothing.
		s.Contains(s.explain(sql, args), "InitPlan", "mode %d", mode)
	}
}

// explain returns the plan Postgres chooses for sql, one line per row.
func (s *BackendSuite) explain(sql string, args []any) string {
	s.T().Helper()

	rows, err := s.pool.Query(s.ctx, "EXPLAIN "+sql, args...)
	s.Require().NoError(err)
	defer rows.Close()

	var plan strings.Builder
	for rows.Next() {
		var line string
		s.Require().NoError(rows.Scan(&line))
		plan.WriteString(line + "\n")
	}
	s.Require().NoError(rows.Err())
	return plan.String()
}

func (s *BackendSuite) TestConcurrentClaimersNeverShareATask() {
	const (
		tasks    = 60
		claimers = 8
	)
	seed := s.newBackend()
	for i := uint64(1); i <= tasks; i++ {
		s.Require().NoError(seed.Enqueue(s.ctx, echoTask(i, i, taskqueue.PriorityNormal, "")))
	}

	var (
		mu      sync.Mutex
		claimed = make(map[uint64]int)
		wg      sync.WaitGroup
	)
	for range claimers {
		backend := s.newBackend() // independent Backend, as another process would have
		wg.Go(func() {
			for {
				lease, err := backend.Claim(s.ctx, testVisibility)
				if errors.Is(err, taskqueue.ErrQueueEmpty) {
					return
				}
				if !s.NoError(err) {
					return
				}
				mu.Lock()
				claimed[lease.Task().ID()]++
				mu.Unlock()
			}
		})
	}
	wg.Wait()

	s.Len(claimed, tasks)
	for id, times := range claimed {
		s.Equal(1, times, "task %d claimed more than once", id)
	}
}
