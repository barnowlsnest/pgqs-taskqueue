package pgtaskqueue

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/barnowlsnest/go-asynctasklib/v2/pkg/taskqueue"
	"github.com/doug-martin/goqu/v9"
	"github.com/stretchr/testify/suite"

	"github.com/barnowlsnest/pgqs-taskqueue/pkg/database"
)

const (
	integrationMaxAttempts = 2
	integrationDequeueWait = 5 * time.Second
)

// QueueIntegrationSuite wires the Postgres Backend and DeadLetter into
// taskqueue.Queue and exercises the retry / dead-letter policy end to end.
// It reuses BackendSuite's setup and helpers and starts its own Postgres
// container.
type QueueIntegrationSuite struct {
	suite.Suite
	base *BackendSuite
}

func TestQueueIntegrationSuite(t *testing.T) {
	suite.Run(t, new(QueueIntegrationSuite))
}

func (s *QueueIntegrationSuite) SetupSuite() {
	s.base = new(BackendSuite)
	s.base.SetT(s.T())
	s.base.SetupSuite()
}

func (s *QueueIntegrationSuite) TearDownSuite() {
	if s.base != nil {
		s.base.TearDownSuite()
	}
}

func (s *QueueIntegrationSuite) SetupTest() {
	s.base.SetT(s.T())
	s.base.SetupTest()
}

func (s *QueueIntegrationSuite) newDeadLetter() *DeadLetter {
	s.T().Helper()

	dlq, err := NewDeadLetter(s.base.pool, testSchema,
		WithQueueName(s.base.queueName), WithRegistry(s.base.registry))
	s.Require().NoError(err)
	return dlq
}

// newQueue wires a fresh Backend and DeadLetter on the test's private queue.
// The queue is closed when the test finishes.
func (s *QueueIntegrationSuite) newQueue() (*taskqueue.Queue, *Backend, *DeadLetter) {
	s.T().Helper()

	backend := s.base.newBackend()
	dlq := s.newDeadLetter()
	queue, err := taskqueue.New(s.base.ctx,
		taskqueue.WithBackend(backend),
		taskqueue.WithDeadLetter(dlq),
		taskqueue.WithMaxAttempts(integrationMaxAttempts),
		taskqueue.WithVisibilityTimeout(time.Minute),
	)
	s.Require().NoError(err)
	s.T().Cleanup(func() { s.NoError(queue.Close(context.Background())) })
	return queue, backend, dlq
}

// taskRows counts every row for the queue, leased or not.
func (s *QueueIntegrationSuite) taskRows() int {
	s.T().Helper()

	return s.base.countRows(goqu.S(testSchema).Table(tasksTable), goqu.C(colQueueName).Eq(s.base.queueName))
}

func (s *QueueIntegrationSuite) requireLens(backend *Backend, dlq *DeadLetter, wantReady, wantDead int) {
	s.T().Helper()

	ready, err := backend.Len(s.base.ctx)
	s.Require().NoError(err)
	s.Equal(wantReady, ready, "backend ready length")

	dead, err := dlq.Len(s.base.ctx)
	s.Require().NoError(err)
	s.Equal(wantDead, dead, "dead-letter length")
}

func (s *QueueIntegrationSuite) requireDurable(task taskqueue.Task, id uint64, payload string) {
	s.T().Helper()

	durable, ok := task.(DurableTask)
	s.Require().True(ok, "task %T is not durable", task)
	s.Equal(id, durable.ID())
	s.Equal(testType, durable.Type())
	s.Equal(payload, string(durable.Payload()))
}

// failUntilDead nacks the task attempt by attempt until the queue routes it
// to the dead-letter store.
func (s *QueueIntegrationSuite) failUntilDead(queue *taskqueue.Queue, id uint64, payload string) {
	s.T().Helper()

	ctx := s.base.ctx
	for attempt := 1; attempt <= integrationMaxAttempts; attempt++ {
		claim, err := queue.Dequeue(ctx, integrationDequeueWait)
		s.Require().NoError(err)
		s.requireDurable(claim.Task(), id, payload)
		s.Require().NoError(claim.Nack(ctx, errors.New("boom")))
	}
}

func (s *QueueIntegrationSuite) TestAckPath() {
	ctx := s.base.ctx
	queue, backend, dlq := s.newQueue()

	s.Require().NoError(queue.Enqueue(ctx, echoTask(1, 1, 0, "ack-me")))
	s.requireLens(backend, dlq, 1, 0)

	claim, err := queue.Dequeue(ctx, integrationDequeueWait)
	s.Require().NoError(err)
	s.requireDurable(claim.Task(), 1, "ack-me")
	s.Require().NoError(claim.Ack(ctx))

	s.requireLens(backend, dlq, 0, 0)
	s.Zero(s.taskRows(), "ack must delete the row")
}

// After the attempt ceiling the task leaves the backend entirely (row
// deleted, not merely unleased) and lands in the DLQ with its Type/Payload.
func (s *QueueIntegrationSuite) TestMaxAttemptsGoesToPostgresDLQ() {
	ctx := s.base.ctx
	queue, backend, dlq := s.newQueue()

	s.Require().NoError(queue.Enqueue(ctx, echoTask(7, 1, 0, "always-fails")))

	// First nack requeues: task is back in the backend, DLQ still empty.
	claim, err := queue.Dequeue(ctx, integrationDequeueWait)
	s.Require().NoError(err)
	s.Require().NoError(claim.Nack(ctx, errors.New("boom")))
	s.requireLens(backend, dlq, 1, 0)

	// Second nack hits the ceiling.
	claim, err = queue.Dequeue(ctx, integrationDequeueWait)
	s.Require().NoError(err)
	s.Require().NoError(claim.Nack(ctx, errors.New("boom")))

	s.requireLens(backend, dlq, 0, 1)
	s.Zero(s.taskRows(), "dead-lettering must drop the task row from the backend")

	dead, err := dlq.List(ctx, 0)
	s.Require().NoError(err)
	s.Require().Len(dead, 1)
	s.requireDurable(dead[0].Task, 7, "always-fails")
	s.EqualError(dead[0].Reason, "boom")
	s.Equal(integrationMaxAttempts, dead[0].Attempts, "attempts is copied from the task row")
	s.Equal(0, s.base.leasedRows(testSchema, s.base.queueName))

	_, err = queue.Dequeue(ctx, 0)
	s.ErrorIs(err, taskqueue.ErrQueueEmpty)
}

func (s *QueueIntegrationSuite) TestRedrive() {
	ctx := s.base.ctx
	queue, backend, dlq := s.newQueue()

	s.Require().NoError(queue.Enqueue(ctx, echoTask(9, 1, 0, "redrive-me")))
	s.failUntilDead(queue, 9, "redrive-me")
	s.requireLens(backend, dlq, 0, 1)

	s.Require().NoError(queue.Redrive(ctx, 9))
	s.requireLens(backend, dlq, 1, 0)

	// The redriven task must still be a DurableTask with its Type/Payload.
	claim, err := queue.Dequeue(ctx, integrationDequeueWait)
	s.Require().NoError(err)
	s.requireDurable(claim.Task(), 9, "redrive-me")
	s.Require().NoError(claim.Ack(ctx))
	s.requireLens(backend, dlq, 0, 0)

	s.ErrorIs(queue.Redrive(ctx, 9), taskqueue.ErrLeaseNotFound)
}

// A worker that finishes after its lease expired must be told so, and the task
// must be redelivered rather than counted as done or dead-lettered.
func (s *QueueIntegrationSuite) TestLateAckIsRejectedAndTaskRedelivered() {
	const visibility = time.Second

	ctx := s.base.ctx
	backend := s.base.newBackend()
	dlq := s.newDeadLetter()
	queue, err := taskqueue.New(ctx,
		taskqueue.WithBackend(backend),
		taskqueue.WithDeadLetter(dlq),
		taskqueue.WithMaxAttempts(integrationMaxAttempts),
		taskqueue.WithVisibilityTimeout(visibility),
		taskqueue.WithReapInterval(50*time.Millisecond),
	)
	s.Require().NoError(err)
	s.T().Cleanup(func() { s.NoError(queue.Close(context.Background())) })

	s.Require().NoError(queue.Enqueue(ctx, echoTask(1, 1, 0, "slow")))

	late, err := queue.Dequeue(ctx, integrationDequeueWait)
	s.Require().NoError(err)
	time.Sleep(visibility + 200*time.Millisecond) // the task outlives its lease

	s.ErrorIs(late.Ack(ctx), taskqueue.ErrLeaseNotFound)

	again, err := queue.Dequeue(ctx, integrationDequeueWait)
	s.Require().NoError(err, "the reaper must requeue the expired lease")
	s.requireDurable(again.Task(), 1, "slow")
	s.Require().NoError(again.Ack(ctx))

	s.requireLens(backend, dlq, 0, 0)
	s.Zero(s.taskRows())
}

// Workers holding an unknown-type lease and an ordinary lease crash. The
// reaper must route both through the normal policy: with MaxAttempts=1 both
// reach the DLQ, the poison row with its original type and payload bytes.
func (s *QueueIntegrationSuite) TestReaperRoutesUnknownTypeWithoutBlockingOthers() {
	ctx := s.base.ctx
	onlyEcho := NewRegistry()
	s.Require().NoError(onlyEcho.Register(bytesCodec{typeName: testType}))
	opts := []Option{WithQueueName(s.base.queueName), WithRegistry(onlyEcho)}
	backend, err := NewBackend(s.base.pool, testSchema, opts...)
	s.Require().NoError(err)
	dlq, err := NewDeadLetter(s.base.pool, testSchema, opts...)
	s.Require().NoError(err)

	ghost := &BytesTask{
		id: 1, seq: 1, priority: taskqueue.PriorityHigh, typeName: "ghost", payload: []byte("raw-bytes"),
	}
	s.Require().NoError(backend.Enqueue(ctx, ghost))
	s.Require().NoError(backend.Enqueue(ctx, echoTask(2, 2, taskqueue.PriorityNormal, "crashed-worker")))

	_, err = backend.Claim(ctx, 100*time.Millisecond) // workers "crash" holding both leases
	s.Require().NoError(err)
	_, err = backend.Claim(ctx, 100*time.Millisecond)
	s.Require().NoError(err)

	queue, err := taskqueue.New(ctx,
		taskqueue.WithBackend(backend),
		taskqueue.WithDeadLetter(dlq),
		taskqueue.WithMaxAttempts(1),
		taskqueue.WithVisibilityTimeout(time.Minute),
		taskqueue.WithReapInterval(50*time.Millisecond),
	)
	s.Require().NoError(err)
	s.T().Cleanup(func() { s.NoError(queue.Close(context.Background())) })

	s.Require().Eventually(func() bool {
		n, lenErr := dlq.Len(ctx)
		return lenErr == nil && n == 2
	}, 10*time.Second, 50*time.Millisecond, "reaper must dead-letter both expired leases")

	s.Zero(s.taskRows(), "dead-lettered rows leave the hot table")
	dead, err := dlq.List(ctx, 0)
	s.Require().NoError(err)
	s.Require().Len(dead, 2)
	byID := map[uint64]DurableTask{}
	for _, d := range dead {
		byID[d.Task.ID()] = d.Task.(DurableTask)
	}
	s.Equal("ghost", byID[1].Type())
	s.Equal([]byte("raw-bytes"), byID[1].Payload())
	s.Equal(testType, byID[2].Type())
}

// A worker without the codec for a row's type must not stop: Dequeue hands
// back the raw envelope, Do fails, and Nack dead-letters it after the attempt
// ceiling while the next task is still served.
func (s *QueueIntegrationSuite) TestDequeueUnknownTypeIsNackedToDLQ() {
	ctx := s.base.ctx
	onlyEcho := NewRegistry()
	s.Require().NoError(onlyEcho.Register(bytesCodec{typeName: testType}))
	opts := []Option{WithQueueName(s.base.queueName), WithRegistry(onlyEcho)}
	backend, err := NewBackend(s.base.pool, testSchema, opts...)
	s.Require().NoError(err)
	dlq, err := NewDeadLetter(s.base.pool, testSchema, opts...)
	s.Require().NoError(err)
	queue, err := taskqueue.New(ctx,
		taskqueue.WithBackend(backend),
		taskqueue.WithDeadLetter(dlq),
		taskqueue.WithMaxAttempts(integrationMaxAttempts),
		taskqueue.WithVisibilityTimeout(time.Minute),
	)
	s.Require().NoError(err)
	s.T().Cleanup(func() { s.NoError(queue.Close(context.Background())) })

	ghost := &BytesTask{
		id: 1, seq: 1, priority: taskqueue.PriorityHigh, typeName: "ghost", payload: []byte("raw-bytes"),
	}
	s.Require().NoError(queue.Enqueue(ctx, ghost))
	s.Require().NoError(queue.Enqueue(ctx, echoTask(2, 2, taskqueue.PriorityNormal, "after-ghost")))

	for range integrationMaxAttempts {
		claim, err := queue.Dequeue(ctx, integrationDequeueWait)
		s.Require().NoError(err)
		s.Require().Equal(uint64(1), claim.Task().ID())
		doErr := claim.Task().Do(ctx)
		s.Require().ErrorIs(doErr, ErrUnknownType)
		s.Require().NoError(claim.Nack(ctx, doErr))
	}
	s.requireLens(backend, dlq, 1, 1)

	claim, err := queue.Dequeue(ctx, integrationDequeueWait)
	s.Require().NoError(err)
	s.requireDurable(claim.Task(), 2, "after-ghost")
	s.Require().NoError(claim.Ack(ctx))

	dead, err := dlq.List(ctx, 0)
	s.Require().NoError(err)
	s.Require().Len(dead, 1)
	raw, ok := dead[0].Task.(DurableTask)
	s.Require().True(ok)
	s.Equal("ghost", raw.Type())
	s.Equal([]byte("raw-bytes"), raw.Payload())
	s.Contains(dead[0].Reason.Error(), ErrUnknownType.Error(), "reason is stored as text, so only the message survives")
}

// A dead-lettered task this process cannot decode must still redrive with its
// original type and payload, so a process that has the codec can run it.
func (s *QueueIntegrationSuite) TestRedriveUnknownTypeKeepsStoredBytes() {
	ctx := s.base.ctx
	onlyEcho := NewRegistry()
	s.Require().NoError(onlyEcho.Register(bytesCodec{typeName: testType}))
	opts := []Option{WithQueueName(s.base.queueName), WithRegistry(onlyEcho)}
	backend, err := NewBackend(s.base.pool, testSchema, opts...)
	s.Require().NoError(err)
	dlq, err := NewDeadLetter(s.base.pool, testSchema, opts...)
	s.Require().NoError(err)
	queue, err := taskqueue.New(ctx,
		taskqueue.WithBackend(backend),
		taskqueue.WithDeadLetter(dlq),
		taskqueue.WithMaxAttempts(1),
		taskqueue.WithVisibilityTimeout(time.Minute),
	)
	s.Require().NoError(err)
	s.T().Cleanup(func() { s.NoError(queue.Close(context.Background())) })

	ghost := &BytesTask{
		id: 1, seq: 3, priority: taskqueue.PriorityHigh, typeName: "ghost", payload: []byte("raw-bytes"),
	}
	s.Require().NoError(queue.Enqueue(ctx, ghost))
	claim, err := queue.Dequeue(ctx, integrationDequeueWait)
	s.Require().NoError(err)
	s.Require().NoError(claim.Nack(ctx, claim.Task().Do(ctx)))
	s.requireLens(backend, dlq, 0, 1)

	s.Require().NoError(queue.Redrive(ctx, 1))
	s.requireLens(backend, dlq, 1, 0)

	withGhost := NewRegistry()
	s.Require().NoError(withGhost.Register(bytesCodec{typeName: "ghost"}))
	capable, err := NewBackend(s.base.pool, testSchema, WithQueueName(s.base.queueName), WithRegistry(withGhost))
	s.Require().NoError(err)
	lease, err := capable.Claim(ctx, time.Minute)
	s.Require().NoError(err)
	task, ok := lease.Task().(DurableTask)
	s.Require().True(ok)
	s.Equal(uint64(1), task.ID())
	s.Equal(uint64(3), task.Seq())
	s.Equal(taskqueue.PriorityHigh, task.Priority())
	s.Equal("ghost", task.Type())
	s.Equal([]byte("raw-bytes"), task.Payload())
	s.NoError(task.Do(ctx), "a process with the codec decodes and runs it")
}

// A queue with its own partitions must behave exactly like one in the
// catch-all partitions: retry, dead-letter (with attempts) and redrive.
func (s *QueueIntegrationSuite) TestPartitionedQueue() {
	ctx := s.base.ctx
	s.Require().NoError(database.AddQueuePartition(ctx, s.base.connStr, testSchema, s.base.queueName))
	queue, backend, dlq := s.newQueue()

	s.Require().NoError(queue.Enqueue(ctx, echoTask(1, 1, 0, "partitioned")))
	s.Equal(1, s.partitionRows("task_queues_q_"+s.base.queueName))
	s.Zero(s.partitionRows("task_queues_default"))

	s.failUntilDead(queue, 1, "partitioned")
	s.requireLens(backend, dlq, 0, 1)
	s.Equal(1, s.partitionRows("dead_letters_q_"+s.base.queueName))
	s.Zero(s.partitionRows("dead_letters_default"))

	dead, err := dlq.List(ctx, 0)
	s.Require().NoError(err)
	s.Require().Len(dead, 1)
	s.Equal(integrationMaxAttempts, dead[0].Attempts)

	s.Require().NoError(queue.Redrive(ctx, 1))
	claim, err := queue.Dequeue(ctx, integrationDequeueWait)
	s.Require().NoError(err)
	s.requireDurable(claim.Task(), 1, "partitioned")
	s.Require().NoError(claim.Ack(ctx))
	s.requireLens(backend, dlq, 0, 0)
}

// partitionRows counts the queue's rows in one partition of the schema.
func (s *QueueIntegrationSuite) partitionRows(partition string) int {
	s.T().Helper()

	return s.base.countRows(goqu.S(testSchema).Table(partition), goqu.C(colQueueName).Eq(s.base.queueName))
}

func (s *QueueIntegrationSuite) TestSurviveNewBackendInstance() {
	ctx := s.base.ctx

	first, _, _ := s.newQueue()
	s.Require().NoError(first.Enqueue(ctx, echoTask(3, 1, 0, "durable")))
	s.Require().NoError(first.Close(ctx))

	// A brand new Backend/DeadLetter/Queue over the same pool and schema
	// sees the task enqueued by the discarded one.
	second, backend, dlq := s.newQueue()
	s.requireLens(backend, dlq, 1, 0)

	claim, err := second.Dequeue(ctx, integrationDequeueWait)
	s.Require().NoError(err)
	s.requireDurable(claim.Task(), 3, "durable")
	s.Require().NoError(claim.Ack(ctx))
	s.requireLens(backend, dlq, 0, 0)
}

// dyingBackend dead-letters a task again right after it is enqueued, as a
// worker that claims and exhausts a redriven task before Redrive removes the
// entry it listed.
type dyingBackend struct {
	*Backend
	dlq *DeadLetter
}

func (b dyingBackend) Enqueue(ctx context.Context, task taskqueue.Task) error {
	if err := b.Backend.Enqueue(ctx, task); err != nil {
		return err
	}
	lease, err := b.Claim(ctx, time.Minute)
	if err != nil {
		return err
	}
	return b.dlq.MoveLease(ctx, lease, errors.New("died again"))
}

// A redriven task that dies again before Redrive removes the listed entry
// must keep its new entry.
func (s *QueueIntegrationSuite) TestRedriveKeepsEntryFromNewerDeath() {
	ctx := s.base.ctx
	backend := s.base.newBackend()
	dlq := s.newDeadLetter()
	s.Require().NoError(backend.Enqueue(ctx, echoTask(9, 1, 0, "dies-twice")))
	lease, err := backend.Claim(ctx, time.Minute)
	s.Require().NoError(err)
	s.Require().NoError(dlq.MoveLease(ctx, lease, errors.New("first death")))

	queue, err := taskqueue.New(ctx,
		taskqueue.WithBackend(dyingBackend{Backend: backend, dlq: dlq}),
		taskqueue.WithDeadLetter(dlq),
		taskqueue.WithMaxAttempts(integrationMaxAttempts),
		taskqueue.WithVisibilityTimeout(time.Minute),
	)
	s.Require().NoError(err)
	s.T().Cleanup(func() { s.NoError(queue.Close(context.Background())) })

	s.Require().NoError(queue.Redrive(ctx, 9))

	dead, err := dlq.List(ctx, 0)
	s.Require().NoError(err)
	s.Require().Len(dead, 1, "the newer death must stay dead-lettered")
	s.requireDurable(dead[0].Task, 9, "dies-twice")
	s.EqualError(dead[0].Reason, "died again")
	s.Zero(s.taskRows())
}
