package pgtaskqueue

import (
	"context"
	"errors"
	"time"

	"github.com/barnowlsnest/go-asynctasklib/v2/pkg/taskqueue"
	"github.com/barnowlsnest/pgqs-harness/v2/postgres"
	"github.com/doug-martin/goqu/v9"
	"github.com/jackc/pgx/v5/pgxpool"
)

// taskqueue.New must dead-letter through MoveLease when the Backend and
// DeadLetter are paired, and fall back to Add + Nack when they are not. The
// two are told apart by a lease whose row has meanwhile been taken over by a
// new token (as after a redrive and a fresh claim): the move matches by token
// and stores nothing, while Add matches by id and writes an entry.
func (s *QueueIntegrationSuite) TestQueueDeadLettersThroughMoveOnlyWhenPaired() {
	otherPool, err := pgxpool.New(s.base.ctx, s.base.connStr)
	s.Require().NoError(err)
	defer otherPool.Close()

	cases := []struct {
		name         string
		dlqPool      *pgxpool.Pool
		expectedDead int
	}{
		{name: "paired uses the token-scoped move", dlqPool: s.base.pool, expectedDead: 0},
		{name: "unpaired falls back to Add by id", dlqPool: otherPool, expectedDead: 1},
	}

	for i, tc := range cases {
		s.Run(tc.name, func() {
			ctx := s.base.ctx
			id := uint64(i + 1)
			backend := s.base.newBackend()
			dlq, err := NewDeadLetter(tc.dlqPool, testSchema,
				WithQueueName(s.base.queueName), WithRegistry(s.base.registry))
			s.Require().NoError(err)
			queue, err := taskqueue.New(ctx,
				taskqueue.WithBackend(backend),
				taskqueue.WithDeadLetter(dlq),
				taskqueue.WithMaxAttempts(1),
				taskqueue.WithVisibilityTimeout(time.Minute),
			)
			s.Require().NoError(err)
			defer func() { s.NoError(queue.Close(context.Background())) }()

			s.Require().NoError(queue.Enqueue(ctx, echoTask(id, id, taskqueue.PriorityNormal, "taken-over")))
			claim, err := queue.Dequeue(ctx, integrationDequeueWait)
			s.Require().NoError(err)
			s.takeOverLease(backend, id)

			s.ErrorIs(claim.Nack(ctx, errors.New("boom")), taskqueue.ErrLeaseNotFound)

			dead, err := dlq.Len(ctx)
			s.Require().NoError(err)
			s.Equal(tc.expectedDead, dead)
			s.Equal(1, s.base.countRows(backend.table, goqu.C(colQueueName).Eq(s.base.queueName),
				goqu.C(colID).Eq(id)), "the taken-over row must stay in the backend")

			s.Require().NoError(dlq.Remove(ctx, id))
		})
	}
}

// takeOverLease gives the task's row a new lease token, as a fresh claim of a
// redriven task would.
func (s *QueueIntegrationSuite) takeOverLease(backend *Backend, id uint64) {
	s.T().Helper()

	sql, args, err := postgres.SQL().Update(backend.table).
		Set(goqu.Record{colLeaseToken: "new-claim"}).
		Where(backend.inQueue(), goqu.C(colID).Eq(id)).
		Prepared(true).
		ToSQL()
	s.Require().NoError(err)

	tag, err := s.base.pool.Exec(s.base.ctx, sql, args...)
	s.Require().NoError(err)
	s.Require().Equal(int64(1), tag.RowsAffected())
}
