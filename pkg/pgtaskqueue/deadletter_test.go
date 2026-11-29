package pgtaskqueue

import (
	"context"
	"errors"
	"math"
	"testing"
	"time"

	"github.com/barnowlsnest/go-asynctasklib/v2/pkg/taskqueue"
	"github.com/barnowlsnest/pgqs-harness/v2/postgres"
	"github.com/doug-martin/goqu/v9"
	"github.com/doug-martin/goqu/v9/exp"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/suite"
)

// DeadLetterSuite reuses BackendSuite's setup and helpers by driving a
// BackendSuite instance bound to this suite's *testing.T. It starts its own
// Postgres container.
type DeadLetterSuite struct {
	suite.Suite
	base *BackendSuite
}

func TestDeadLetterSuite(t *testing.T) {
	suite.Run(t, new(DeadLetterSuite))
}

func (s *DeadLetterSuite) SetupSuite() {
	s.base = new(BackendSuite)
	s.base.SetT(s.T())
	s.base.SetupSuite()
}

func (s *DeadLetterSuite) TearDownSuite() {
	if s.base != nil {
		s.base.TearDownSuite()
	}
}

func (s *DeadLetterSuite) SetupTest() {
	s.base.SetT(s.T())
	s.base.SetupTest()
}

func (s *DeadLetterSuite) newDeadLetter() *DeadLetter {
	s.T().Helper()

	dlq, err := NewDeadLetter(s.base.pool, testSchema,
		WithQueueName(s.base.queueName), WithRegistry(s.base.registry))
	s.Require().NoError(err)
	return dlq
}

// seedTaskRow inserts the leased backend row Add copies from, as
// taskqueue.Queue leaves it in place until after Add. Without it, or without
// its lease, Add writes nothing.
func (s *DeadLetterSuite) seedTaskRow(queue string, id uint64, attempt int) {
	s.T().Helper()

	sql, args, err := postgres.SQL().Insert(goqu.S(testSchema).Table(tasksTable)).
		Rows(goqu.Record{
			colQueueName: queue, colID: id, colSeq: 0, colPriority: 0, colType: "", colPayload: []byte{}, colAttempt: attempt,
			colLeaseToken: "seeded", colLeaseDeadline: goqu.L("now()"),
		}).
		OnConflict(goqu.DoUpdate(colQueueName+", "+colID, goqu.Record{colAttempt: goqu.T("excluded").Col(colAttempt)})).
		Prepared(true).
		ToSQL()
	s.Require().NoError(err)

	_, err = s.base.pool.Exec(s.base.ctx, sql, args...)
	s.Require().NoError(err)
}

// dropTaskRow deletes the backend row, as Ack or the dead-letter Nack does.
func (s *DeadLetterSuite) dropTaskRow(queue string, id uint64) {
	s.T().Helper()

	sql, args, err := postgres.SQL().Delete(goqu.S(testSchema).Table(tasksTable)).
		Where(goqu.C(colQueueName).Eq(queue), goqu.C(colID).Eq(id)).
		Prepared(true).
		ToSQL()
	s.Require().NoError(err)

	_, err = s.base.pool.Exec(s.base.ctx, sql, args...)
	s.Require().NoError(err)
}

func (s *DeadLetterSuite) TestAddListRemoveLen() {
	ctx := s.base.ctx
	dlq := s.newDeadLetter()

	n, err := dlq.Len(ctx)
	s.Require().NoError(err)
	s.Zero(n)

	before := time.Now()
	s.seedTaskRow(s.base.queueName, 1, 1)
	s.Require().NoError(dlq.Add(ctx, echoTask(1, 10, taskqueue.PriorityHigh, "one"), errors.New("boom one")))
	s.seedTaskRow(s.base.queueName, 2, 1)
	s.Require().NoError(dlq.Add(ctx, echoTask(2, 20, taskqueue.PriorityLow, "two"), errors.New("boom two")))

	n, err = dlq.Len(ctx)
	s.Require().NoError(err)
	s.Equal(2, n)

	listed, err := dlq.List(ctx, 0)
	s.Require().NoError(err)
	s.Require().Len(listed, 2)

	byID := map[uint64]taskqueue.DeadTask{}
	for _, dead := range listed {
		byID[dead.Task.ID()] = dead
	}
	one := byID[1]
	s.Require().NotNil(one.Task)
	s.EqualError(one.Reason, "boom one")
	s.WithinDuration(before, one.DeadAt, 10*time.Second)
	durable, ok := one.Task.(DurableTask)
	s.Require().True(ok, "listed task must stay durable so it can be redriven")
	s.Equal(uint64(10), durable.Seq())
	s.Equal(taskqueue.PriorityHigh, durable.Priority())
	s.Equal(testType, durable.Type())
	s.Equal([]byte("one"), durable.Payload())
	s.EqualError(byID[2].Reason, "boom two")

	limited, err := dlq.List(ctx, 1)
	s.Require().NoError(err)
	s.Len(limited, 1)

	negative, err := dlq.List(ctx, -1)
	s.Require().NoError(err)
	s.Len(negative, 2, "limit <= 0 lists everything")

	s.Require().NoError(dlq.Remove(ctx, 1))
	n, err = dlq.Len(ctx)
	s.Require().NoError(err)
	s.Equal(1, n)

	s.Require().NoError(dlq.Remove(ctx, 1), "removing a missing id is a no-op")
	s.Require().NoError(dlq.Remove(ctx, 999))
	n, err = dlq.Len(ctx)
	s.Require().NoError(err)
	s.Equal(1, n)
}

func (s *DeadLetterSuite) TestAddOverwritesSameID() {
	ctx := s.base.ctx
	dlq := s.newDeadLetter()

	s.seedTaskRow(s.base.queueName, 5, 1)
	s.Require().NoError(dlq.Add(ctx, echoTask(5, 1, taskqueue.PriorityLow, "first"), errors.New("first failure")))
	s.Require().NoError(dlq.Add(ctx, echoTask(5, 2, taskqueue.PriorityHigh, "second"), errors.New("second failure")))

	n, err := dlq.Len(ctx)
	s.Require().NoError(err)
	s.Equal(1, n)

	listed, err := dlq.List(ctx, 0)
	s.Require().NoError(err)
	s.Require().Len(listed, 1)
	task := listed[0].Task.(DurableTask)
	s.Equal(uint64(2), task.Seq())
	s.Equal(taskqueue.PriorityHigh, task.Priority())
	s.Equal([]byte("second"), task.Payload())
	s.EqualError(listed[0].Reason, "second failure")
}

func (s *DeadLetterSuite) TestAddRejectsNonDurable() {
	dlq := s.newDeadLetter()

	err := dlq.Add(s.base.ctx, plainTask{}, errors.New("boom"))
	s.ErrorIs(err, ErrNotDurable)

	err = dlq.Add(s.base.ctx, nil, errors.New("boom"))
	s.ErrorIs(err, taskqueue.ErrTaskNil)

	err = dlq.Add(s.base.ctx, (*BytesTask)(nil), errors.New("boom"))
	s.ErrorIs(err, taskqueue.ErrTaskNil)

	n, err := dlq.Len(s.base.ctx)
	s.Require().NoError(err)
	s.Zero(n)
}

func (s *DeadLetterSuite) TestAddNilReason() {
	dlq := s.newDeadLetter()

	s.seedTaskRow(s.base.queueName, 1, 1)
	s.Require().NoError(dlq.Add(s.base.ctx, echoTask(1, 1, taskqueue.PriorityNormal, "x"), nil))

	listed, err := dlq.List(s.base.ctx, 0)
	s.Require().NoError(err)
	s.Require().Len(listed, 1)
}

// One undecodable row must not block listing (and therefore Redrive) for the
// whole queue: it comes back as a raw envelope next to the decodable rows.
func (s *DeadLetterSuite) TestListUnknownTypeReturnsEnvelope() {
	ctx := s.base.ctx
	full := s.newDeadLetter()
	ghost := &BytesTask{
		id: 1, seq: 4, priority: taskqueue.PriorityHigh, typeName: "ghost", payload: []byte("raw-bytes"),
	}
	s.seedTaskRow(s.base.queueName, 1, 1)
	s.Require().NoError(full.Add(ctx, ghost, errors.New("boom")))
	s.seedTaskRow(s.base.queueName, 2, 1)
	s.Require().NoError(full.Add(ctx, echoTask(2, 5, taskqueue.PriorityNormal, "known"), errors.New("bang")))

	onlyEcho := NewRegistry()
	s.Require().NoError(onlyEcho.Register(bytesCodec{typeName: testType}))
	narrow, err := NewDeadLetter(s.base.pool, testSchema, WithQueueName(s.base.queueName), WithRegistry(onlyEcho))
	s.Require().NoError(err)

	listed, err := narrow.List(ctx, 0)

	s.Require().NoError(err)
	s.Require().Len(listed, 2)
	byID := map[uint64]taskqueue.DeadTask{}
	for _, d := range listed {
		byID[d.Task.ID()] = d
	}
	raw, ok := byID[1].Task.(DurableTask)
	s.Require().True(ok, "envelope must be a DurableTask so Redrive can re-enqueue it")
	s.Equal(uint64(4), raw.Seq())
	s.Equal(taskqueue.PriorityHigh, raw.Priority())
	s.Equal("ghost", raw.Type())
	s.Equal([]byte("raw-bytes"), raw.Payload())
	s.ErrorIs(raw.Do(ctx), ErrUnknownType)
	s.EqualError(byID[1].Reason, "boom")
	s.Equal([]byte("known"), byID[2].Task.(DurableTask).Payload())

	n, err := narrow.Len(ctx)
	s.Require().NoError(err)
	s.Equal(2, n, "listing must not delete rows")
}

func (s *DeadLetterSuite) TestListReturnsOldestFirst() {
	ctx := s.base.ctx
	dlq := s.newDeadLetter()

	// Higher ids die first so dead_at, not the id tie-break, decides the order.
	for _, id := range []uint64{3, 2, 1} {
		s.seedTaskRow(s.base.queueName, id, 1)
		s.Require().NoError(dlq.Add(ctx, echoTask(id, id, taskqueue.PriorityNormal, ""), errors.New("boom")))
		time.Sleep(5 * time.Millisecond)
	}

	listed, err := dlq.List(ctx, 0)
	s.Require().NoError(err)
	ids := make([]uint64, 0, len(listed))
	for _, d := range listed {
		ids = append(ids, d.Task.ID())
	}
	s.Equal([]uint64{3, 2, 1}, ids)

	limited, err := dlq.List(ctx, 2)
	s.Require().NoError(err)
	s.Require().Len(limited, 2)
	s.Equal(uint64(3), limited[0].Task.ID())
	s.Equal(uint64(2), limited[1].Task.ID())
}

// Without a task row (already acked, dead-lettered by another settler, or kept
// in another store) Add must write nothing and report ErrLeaseNotFound, so the
// queue does not drop the task from its backend.
func (s *DeadLetterSuite) TestAddWithoutTaskRowReportsLeaseNotFound() {
	ctx := s.base.ctx
	dlq := s.newDeadLetter()

	s.ErrorIs(dlq.Add(ctx, echoTask(1, 1, taskqueue.PriorityNormal, ""), errors.New("boom")), taskqueue.ErrLeaseNotFound)

	n, err := dlq.Len(ctx)
	s.Require().NoError(err)
	s.Zero(n)
}

// Attempts is copied from the task row at Add time.
func (s *DeadLetterSuite) TestAddCopiesAttemptsFromTaskRow() {
	ctx := s.base.ctx
	dlq := s.newDeadLetter()
	s.seedTaskRow(s.base.queueName, 1, 3)

	s.Require().NoError(dlq.Add(ctx, echoTask(1, 1, taskqueue.PriorityNormal, ""), errors.New("boom")))

	listed, err := dlq.List(ctx, 0)
	s.Require().NoError(err)
	s.Require().Len(listed, 1)
	s.Equal(3, listed[0].Attempts)
}

// Two settlers dead-letter the same task: the first adds and drops the row,
// so the late one must leave the first entry (attempts, reason) untouched.
func (s *DeadLetterSuite) TestLateSecondSettlerKeepsFirstEntry() {
	ctx := s.base.ctx
	dlq := s.newDeadLetter()
	s.seedTaskRow(s.base.queueName, 1, 3)

	s.Require().NoError(dlq.Add(ctx, echoTask(1, 1, taskqueue.PriorityNormal, "first"), errors.New("first")))
	s.dropTaskRow(s.base.queueName, 1)
	s.ErrorIs(dlq.Add(ctx, echoTask(1, 1, taskqueue.PriorityNormal, "late"), errors.New("late")), taskqueue.ErrLeaseNotFound)

	listed, err := dlq.List(ctx, 0)
	s.Require().NoError(err)
	s.Require().Len(listed, 1)
	s.Equal(3, listed[0].Attempts)
	s.EqualError(listed[0].Reason, "first")
	s.Equal([]byte("first"), listed[0].Task.(DurableTask).Payload())
}

func (s *DeadLetterSuite) TestAddRejectsValuesAboveBigint() {
	dlq := s.newDeadLetter()
	huge := uint64(math.MaxInt64) + 1

	for name, task := range map[string]*BytesTask{
		"id":       {id: huge, seq: 1, typeName: testType},
		"seq":      {id: 1, seq: huge, typeName: testType},
		"priority": {id: 1, seq: 1, priority: taskqueue.Priority(huge), typeName: testType},
	} {
		s.Run(name, func() {
			s.ErrorContains(dlq.Add(s.base.ctx, task, errors.New("boom")), "greater than maximum value")
		})
	}
	n, err := dlq.Len(s.base.ctx)
	s.Require().NoError(err)
	s.Zero(n)
}

func (s *DeadLetterSuite) TestQueueIsolation() {
	ctx := s.base.ctx
	a := s.newDeadLetter()
	b, err := NewDeadLetter(s.base.pool, testSchema,
		WithQueueName(s.base.queueName+"_other"), WithRegistry(s.base.registry))
	s.Require().NoError(err)

	s.seedTaskRow(s.base.queueName, 1, 1)
	s.Require().NoError(a.Add(ctx, echoTask(1, 1, taskqueue.PriorityNormal, "a"), errors.New("a")))
	s.seedTaskRow(s.base.queueName+"_other", 1, 1)
	s.Require().NoError(b.Add(ctx, echoTask(1, 1, taskqueue.PriorityNormal, "b"), errors.New("b")))
	s.Require().NoError(a.Remove(ctx, 1))

	n, err := b.Len(ctx)
	s.Require().NoError(err)
	s.Equal(1, n)
	n, err = a.Len(ctx)
	s.Require().NoError(err)
	s.Zero(n)
}

func (s *DeadLetterSuite) TestConstructorValidation() {
	_, err := NewDeadLetter(s.base.pool, "", WithRegistry(s.base.registry))
	s.ErrorIs(err, ErrEmptySchema)

	_, err = NewDeadLetter(s.base.pool, testSchema)
	s.Error(err, "registry is required")

	_, err = NewDeadLetter(nil, testSchema, WithRegistry(s.base.registry))
	s.Error(err)

	_, err = NewDeadLetter(s.base.pool, testSchema, WithRegistry(s.base.registry), WithMode(taskqueue.ModeFIFO))
	s.NoError(err, "mode is accepted and ignored")
}

func (s *DeadLetterSuite) TestCanceledContext() {
	dlq := s.newDeadLetter()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	s.ErrorIs(dlq.Add(ctx, echoTask(1, 1, taskqueue.PriorityNormal, "x"), errors.New("x")), context.Canceled)
	_, err := dlq.List(ctx, 0)
	s.ErrorIs(err, context.Canceled)
	s.ErrorIs(dlq.Remove(ctx, 1), context.Canceled)
	_, err = dlq.Len(ctx)
	s.ErrorIs(err, context.Canceled)
}

// A worker's Ack that started before the deadline but waited on the row while
// a reaper dead-lettered it must fail, or the task would be both acked and
// dead-lettered. The test plays the reaper inside its own transaction: it locks
// the row first, so the Ack is waiting on it, then runs the dead-letter
// statement once the lease has expired and commits. Both the atomic move and
// the Add fallback (used when the backend is not paired) are covered.
func (s *DeadLetterSuite) TestAckWaitingOnReaperDeadLetterFails() {
	cases := []struct {
		name      string
		id        uint64
		statement func(dlq *DeadLetter, lease taskqueue.Lease, reason error) (string, []any, error)
		rowLeft   bool
	}{
		{
			name: "move",
			id:   1,
			statement: func(dlq *DeadLetter, lease taskqueue.Lease, reason error) (string, []any, error) {
				return dlq.moveSQL(lease.Token(), reason)
			},
		},
		{
			name: "add fallback",
			id:   2,
			statement: func(dlq *DeadLetter, lease taskqueue.Lease, reason error) (string, []any, error) {
				return dlq.addSQL(lease.Task().(DurableTask), reason)
			},
			rowLeft: true,
		},
	}

	for _, tc := range cases {
		s.Run(tc.name, func() {
			s.runAckWaitingOnReaper(tc.id, tc.statement, tc.rowLeft)
		})
	}
}

func (s *DeadLetterSuite) runAckWaitingOnReaper(
	id uint64,
	statement func(dlq *DeadLetter, lease taskqueue.Lease, reason error) (string, []any, error),
	rowLeft bool,
) {
	s.T().Helper()

	// The lease must outlast the setup below on a slow machine, and the expiry
	// wait must outlast the lease.
	const (
		leaseFor     = 5 * time.Second
		expiryWithin = leaseFor + 5*time.Second
	)

	ctx := s.base.ctx
	backend := s.base.newBackend()
	dlq := s.newDeadLetter()
	s.Require().NoError(backend.Enqueue(ctx, echoTask(id, id, taskqueue.PriorityNormal, "slow")))
	lease, err := backend.Claim(ctx, leaseFor)
	s.Require().NoError(err)

	reaper, err := s.base.pool.Begin(ctx)
	s.Require().NoError(err)
	defer func() { _ = reaper.Rollback(context.WithoutCancel(ctx)) }()
	s.execIn(reaper, postgres.SQL().From(backend.table).Select(colID).
		Where(backend.leased(lease.Token())).ForUpdate(exp.Wait).Prepared(true))

	ackErr := make(chan error, 1)
	go func() { ackErr <- backend.Ack(ctx, lease.Token()) }()

	// Eventually runs its condition in another goroutine, where Require must
	// not be called; query errors just keep it waiting until it times out.
	// Only the Ack's own DELETE counts: any other session waiting on a lock
	// would let this pass before the Ack is blocked on the row.
	s.Require().Eventually(func() bool {
		n, err := queryCount(ctx, s.base.pool, goqu.S("pg_catalog").Table("pg_stat_activity"),
			goqu.C("wait_event_type").Eq("Lock"), goqu.C("state").Eq("active"),
			goqu.C("query").Like(`DELETE FROM "`+testSchema+`"."`+tasksTable+`" %`))
		return err == nil && n > 0
	}, 5*time.Second, 10*time.Millisecond, "Ack must be waiting on the row lock")
	s.Require().Equal(1, s.countIn(reaper, backend.table,
		backend.leased(lease.Token()), goqu.C(colLeaseDeadline).Gt(goqu.L("clock_timestamp()"))),
		"Ack must have started while the lease was still live")

	s.Require().Eventually(func() bool {
		n, err := queryCount(ctx, reaper, backend.table,
			backend.leased(lease.Token()), goqu.C(colLeaseDeadline).Lte(goqu.L("clock_timestamp()")))
		return err == nil && n == 1
	}, expiryWithin, 25*time.Millisecond, "lease must expire while Ack waits")

	sql, args, err := statement(dlq, lease, errors.New("lease expired"))
	s.Require().NoError(err)
	_, err = reaper.Exec(ctx, sql, args...)
	s.Require().NoError(err)
	s.Require().NoError(reaper.Commit(ctx))

	s.ErrorIs(<-ackErr, taskqueue.ErrLeaseNotFound, "a late Ack must not delete a dead-lettered task")
	dead, err := dlq.List(ctx, 0)
	s.Require().NoError(err)
	s.Require().Len(dead, 1)
	s.Equal(id, dead[0].Task.ID())

	if rowLeft {
		s.Require().NoError(backend.Nack(ctx, lease.Token(), false), "after Add the reaper finishes with Nack")
		return
	}
	s.ErrorIs(backend.Nack(ctx, lease.Token(), false), taskqueue.ErrLeaseNotFound, "the move already removed the row")
	s.Require().NoError(dlq.Remove(ctx, id))
}

// execIn runs a prepared goqu query inside tx, discarding its rows.
func (s *DeadLetterSuite) execIn(tx pgx.Tx, q sqlBuilder) {
	s.T().Helper()

	sql, args, err := q.ToSQL()
	s.Require().NoError(err)
	_, err = tx.Exec(s.base.ctx, sql, args...)
	s.Require().NoError(err)
}

// countIn counts the rows of table matching every condition, inside tx.
func (s *DeadLetterSuite) countIn(tx pgx.Tx, table exp.IdentifierExpression, where ...exp.Expression) int {
	s.T().Helper()

	count, err := queryCount(s.base.ctx, tx, table, where...)
	s.Require().NoError(err)
	return count
}

// rowQuerier is satisfied by both a pool and a transaction.
type rowQuerier interface {
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

// queryCount counts the rows of table matching every condition. It returns
// errors instead of failing the test, so it is safe inside Eventually.
func queryCount(ctx context.Context, q rowQuerier, table exp.IdentifierExpression, where ...exp.Expression) (int, error) {
	sql, args, err := postgres.SQL().From(table).Select(goqu.COUNT(goqu.Star())).Where(where...).Prepared(true).ToSQL()
	if err != nil {
		return 0, err
	}

	var count int
	err = q.QueryRow(ctx, sql, args...).Scan(&count)
	return count, err
}

// PostgreSQL text rejects NUL bytes and invalid UTF-8; Add must still store
// the entry with the reason cleaned.
func (s *DeadLetterSuite) TestAddUnstorableReason() {
	dlq := s.newDeadLetter()

	s.seedTaskRow(s.base.queueName, 1, 1)
	s.Require().NoError(dlq.Add(s.base.ctx, echoTask(1, 1, taskqueue.PriorityNormal, "x"), errors.New("bo\x00om \xff")))

	listed, err := dlq.List(s.base.ctx, 0)
	s.Require().NoError(err)
	s.Require().Len(listed, 1)
	s.EqualError(listed[0].Reason, "boom �")
}

// A task that is ready again (redriven, or requeued) holds no lease. A stale
// settler calling Add for it must not dead-letter it while it waits in the
// queue.
func (s *DeadLetterSuite) TestAddSkipsUnleasedRow() {
	ctx := s.base.ctx
	backend := s.base.newBackend()
	dlq := s.newDeadLetter()
	s.Require().NoError(backend.Enqueue(ctx, echoTask(1, 1, taskqueue.PriorityNormal, "x")))

	err := dlq.Add(ctx, echoTask(1, 1, taskqueue.PriorityNormal, "x"), errors.New("stale"))

	s.ErrorIs(err, taskqueue.ErrLeaseNotFound)
	dead, err := dlq.Len(ctx)
	s.Require().NoError(err)
	s.Zero(dead, "nothing may be dead-lettered")
	ready, err := backend.Len(ctx)
	s.Require().NoError(err)
	s.Equal(1, ready, "the task must stay ready")
}

func (s *DeadLetterSuite) TestRemoveEntry() {
	ctx := s.base.ctx
	dlq := s.newDeadLetter()

	s.seedTaskRow(s.base.queueName, 1, 1)
	s.Require().NoError(dlq.Add(ctx, echoTask(1, 1, 0, "first"), errors.New("first death")))
	older, err := dlq.List(ctx, 0)
	s.Require().NoError(err)
	s.Require().Len(older, 1)

	s.Require().NoError(dlq.Add(ctx, echoTask(1, 1, 0, "second"), errors.New("second death")))
	s.Require().NoError(dlq.RemoveEntry(ctx, older[0]), "a replaced entry is not an error")

	newer, err := dlq.List(ctx, 0)
	s.Require().NoError(err)
	s.Require().Len(newer, 1, "removing the older listing must keep the newer death")
	s.EqualError(newer[0].Reason, "second death")

	s.Require().NoError(dlq.RemoveEntry(ctx, newer[0]))
	n, err := dlq.Len(ctx)
	s.Require().NoError(err)
	s.Zero(n)

	s.Require().NoError(dlq.RemoveEntry(ctx, newer[0]), "removing a missing entry is a no-op")
}

func (s *DeadLetterSuite) TestRemoveEntryRejectsNilTaskAndCanceledContext() {
	dlq := s.newDeadLetter()
	var nilTask *BytesTask

	s.ErrorIs(dlq.RemoveEntry(s.base.ctx, taskqueue.DeadTask{}), taskqueue.ErrTaskNil)
	s.ErrorIs(dlq.RemoveEntry(s.base.ctx, taskqueue.DeadTask{Task: nilTask}), taskqueue.ErrTaskNil)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	s.ErrorIs(dlq.RemoveEntry(ctx, taskqueue.DeadTask{Task: echoTask(1, 1, 0, "x")}), context.Canceled)
}

// Two deaths of the same task inside one transaction see the same now(). The
// newer must still get a later dead_at, or RemoveEntry with the older listing
// would delete it.
func (s *DeadLetterSuite) TestNewerDeathGetsLaterDeadAtOnSameClock() {
	ctx := s.base.ctx
	dlq := s.newDeadLetter()
	s.seedTaskRow(s.base.queueName, 1, 1)

	tx, err := s.base.pool.Begin(ctx)
	s.Require().NoError(err)
	defer func() { _ = tx.Rollback(ctx) }()

	deadAtAfterAdd := func(reason string) time.Time {
		s.T().Helper()
		sql, args, err := dlq.addSQL(echoTask(1, 1, 0, reason), errors.New(reason))
		s.Require().NoError(err)
		_, err = tx.Exec(ctx, sql, args...)
		s.Require().NoError(err)

		sql, args, err = postgres.SQL().From(dlq.table).Select(colDeadAt).
			Where(dlq.inQueue(), goqu.C(colID).Eq(1)).Prepared(true).ToSQL()
		s.Require().NoError(err)
		var deadAt time.Time
		s.Require().NoError(tx.QueryRow(ctx, sql, args...).Scan(&deadAt))
		return deadAt
	}

	older := deadAtAfterAdd("first death")
	newer := deadAtAfterAdd("second death")
	s.True(newer.After(older), "a newer death must get a later dead_at: older %s, newer %s", older, newer)
}
