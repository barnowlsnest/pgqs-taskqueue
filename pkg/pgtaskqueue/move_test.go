package pgtaskqueue

import (
	"context"
	"errors"

	"github.com/barnowlsnest/go-asynctasklib/v2/pkg/taskqueue"
	"github.com/doug-martin/goqu/v9"
	"github.com/jackc/pgx/v5/pgxpool"
)

// MovesFrom must only pair a Backend on the same pool, schema and queue, since
// MoveLease deletes from its own schema's task table.
func (s *DeadLetterSuite) TestMovesFrom() {
	const otherSchema = "tq_move_other"
	s.Require().NoError(s.base.rollOut(otherSchema))

	otherPool, err := pgxpool.New(s.base.ctx, s.base.connStr)
	s.Require().NoError(err)
	defer otherPool.Close()

	dlq := s.newDeadLetter()
	withOpts := func(pool *pgxpool.Pool, schema, queue string) taskqueue.Backend {
		s.T().Helper()
		backend, err := NewBackend(pool, schema, WithQueueName(queue), WithRegistry(s.base.registry))
		s.Require().NoError(err)
		return backend
	}

	cases := []struct {
		name     string
		backend  taskqueue.Backend
		expected bool
	}{
		{name: "same pool, schema and queue", backend: withOpts(s.base.pool, testSchema, s.base.queueName), expected: true},
		{name: "other queue", backend: withOpts(s.base.pool, testSchema, s.base.queueName+"_other")},
		{name: "other schema", backend: withOpts(s.base.pool, otherSchema, s.base.queueName)},
		{name: "other pool", backend: withOpts(otherPool, testSchema, s.base.queueName)},
		{name: "memory backend", backend: taskqueue.NewMemoryBackend(taskqueue.ModePriority)},
		{name: "nil Backend pointer", backend: (*Backend)(nil)},
	}
	for _, tc := range cases {
		s.Run(tc.name, func() {
			s.Equal(tc.expected, dlq.MovesFrom(tc.backend))
		})
	}
}

func (s *DeadLetterSuite) TestMoveLeaseNilLease() {
	dlq := s.newDeadLetter()

	s.Error(dlq.MoveLease(s.base.ctx, nil, errors.New("boom")))
	s.Error(dlq.MoveLease(s.base.ctx, (*lease)(nil), errors.New("boom")))
}

// The move copies the row itself, so even a type this process cannot decode
// keeps its stored bytes, and the attempt count comes along.
func (s *DeadLetterSuite) TestMoveLeaseMovesRowByToken() {
	ctx := s.base.ctx
	backend := s.base.newBackend()
	dlq := s.newDeadLetter()
	ghost := &BytesTask{id: 5, seq: 9, priority: taskqueue.PriorityHigh, typeName: "ghost", payload: []byte("raw")}
	s.Require().NoError(backend.Enqueue(ctx, ghost))

	lease, err := backend.Claim(ctx, testVisibility)
	s.Require().NoError(err)
	s.Require().NoError(dlq.MoveLease(ctx, lease, errors.New("boom")))

	s.Zero(s.base.countRows(backend.table, goqu.C(colQueueName).Eq(s.base.queueName)), "the task row must be gone")
	dead, err := dlq.List(ctx, 0)
	s.Require().NoError(err)
	s.Require().Len(dead, 1)
	raw, ok := dead[0].Task.(DurableTask)
	s.Require().True(ok)
	s.Equal(uint64(5), raw.ID())
	s.Equal(uint64(9), raw.Seq())
	s.Equal(taskqueue.PriorityHigh, raw.Priority())
	s.Equal("ghost", raw.Type())
	s.Equal([]byte("raw"), raw.Payload())
	s.EqualError(dead[0].Reason, "boom")
	s.Equal(1, dead[0].Attempts)

	s.ErrorIs(dlq.MoveLease(ctx, lease, errors.New("again")), taskqueue.ErrLeaseNotFound)
	dead, err = dlq.List(ctx, 0)
	s.Require().NoError(err)
	s.Require().Len(dead, 1)
	s.EqualError(dead[0].Reason, "boom", "a second move must not touch the entry")
}

func (s *DeadLetterSuite) TestMoveLeaseNilReason() {
	ctx := s.base.ctx
	backend := s.base.newBackend()
	dlq := s.newDeadLetter()
	s.Require().NoError(backend.Enqueue(ctx, echoTask(1, 1, taskqueue.PriorityNormal, "")))
	lease, err := backend.Claim(ctx, testVisibility)
	s.Require().NoError(err)

	s.Require().NoError(dlq.MoveLease(ctx, lease, nil))

	dead, err := dlq.List(ctx, 0)
	s.Require().NoError(err)
	s.Require().Len(dead, 1)
	s.EqualError(dead[0].Reason, "")
}

// A settler holding a stale lease must not dead-letter the task once it has
// been redriven under the same id: the old token no longer matches.
func (s *DeadLetterSuite) TestMoveLeaseStaleAfterRedriveIsRejected() {
	ctx := s.base.ctx
	backend := s.base.newBackend()
	dlq := s.newDeadLetter()
	task := echoTask(1, 1, taskqueue.PriorityNormal, "redriven")
	s.Require().NoError(backend.Enqueue(ctx, task))
	stale, err := backend.Claim(ctx, testVisibility)
	s.Require().NoError(err)

	s.Require().NoError(dlq.MoveLease(ctx, stale, errors.New("first settler")))
	s.Require().NoError(backend.Enqueue(ctx, task))
	s.Require().NoError(dlq.Remove(ctx, task.ID()))

	s.ErrorIs(dlq.MoveLease(ctx, stale, errors.New("stale settler")), taskqueue.ErrLeaseNotFound)

	n, err := dlq.Len(ctx)
	s.Require().NoError(err)
	s.Zero(n, "the redriven task must not be dead-lettered")
	ready, err := backend.Len(ctx)
	s.Require().NoError(err)
	s.Equal(1, ready)
}

func (s *DeadLetterSuite) TestMoveLeaseCanceledContext() {
	backend := s.base.newBackend()
	dlq := s.newDeadLetter()
	s.Require().NoError(backend.Enqueue(s.base.ctx, echoTask(1, 1, taskqueue.PriorityNormal, "")))
	lease, err := backend.Claim(s.base.ctx, testVisibility)
	s.Require().NoError(err)

	ctx, cancel := context.WithCancel(s.base.ctx)
	cancel()

	s.ErrorIs(dlq.MoveLease(ctx, lease, nil), context.Canceled)
	s.Equal(1, s.base.countRows(backend.table, goqu.C(colLeaseToken).Eq(lease.Token())))
}

// PostgreSQL text rejects NUL bytes and invalid UTF-8. Such a reason must not
// fail the move, or the failure reason is lost and the task waits for the reaper.
func (s *DeadLetterSuite) TestMoveLeaseUnstorableReason() {
	ctx := s.base.ctx
	backend := s.base.newBackend()
	dlq := s.newDeadLetter()
	s.Require().NoError(backend.Enqueue(ctx, echoTask(1, 1, taskqueue.PriorityNormal, "")))
	lease, err := backend.Claim(ctx, testVisibility)
	s.Require().NoError(err)

	s.Require().NoError(dlq.MoveLease(ctx, lease, errors.New("bo\x00om \xff")))

	dead, err := dlq.List(ctx, 0)
	s.Require().NoError(err)
	s.Require().Len(dead, 1)
	s.EqualError(dead[0].Reason, "boom �")
}
