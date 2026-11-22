package pgtaskqueue

import (
	"context"
	"errors"
	"math"
	"testing"
	"time"

	"github.com/barnowlsnest/go-asynctasklib/v2/pkg/taskqueue"
	"github.com/stretchr/testify/suite"
)

var _ taskqueue.DeadLetter = (*DeadLetter)(nil)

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

func (s *DeadLetterSuite) TestAddListRemoveLen() {
	ctx := s.base.ctx
	dlq := s.newDeadLetter()

	n, err := dlq.Len(ctx)
	s.Require().NoError(err)
	s.Zero(n)

	before := time.Now()
	s.Require().NoError(dlq.Add(ctx, echoTask(1, 10, taskqueue.PriorityHigh, "one"), errors.New("boom one")))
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

	n, err := dlq.Len(s.base.ctx)
	s.Require().NoError(err)
	s.Zero(n)
}

func (s *DeadLetterSuite) TestAddNilReason() {
	dlq := s.newDeadLetter()

	s.Require().NoError(dlq.Add(s.base.ctx, echoTask(1, 1, taskqueue.PriorityNormal, "x"), nil))

	listed, err := dlq.List(s.base.ctx, 0)
	s.Require().NoError(err)
	s.Require().Len(listed, 1)
}

// Supersedes the earlier "error on first undecodable row" pin: one poison row
// must not block listing (and therefore Redrive) for the whole queue.
func (s *DeadLetterSuite) TestListUnknownTypeReturnsEnvelope() {
	ctx := s.base.ctx
	full := s.newDeadLetter()
	ghost := &BytesTask{
		id: 1, seq: 4, priority: taskqueue.PriorityHigh, typeName: "ghost", payload: []byte("raw-bytes"),
	}
	s.Require().NoError(full.Add(ctx, ghost, errors.New("boom")))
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

// Without a matching task row (Add called directly) there is no attempt count
// to copy, so it is stored as 0.
func (s *DeadLetterSuite) TestAddWithoutTaskRowStoresZeroAttempts() {
	ctx := s.base.ctx
	dlq := s.newDeadLetter()

	s.Require().NoError(dlq.Add(ctx, echoTask(1, 1, taskqueue.PriorityNormal, ""), errors.New("boom")))

	listed, err := dlq.List(ctx, 0)
	s.Require().NoError(err)
	s.Require().Len(listed, 1)
	s.Zero(listed[0].Attempts)
}

func (s *DeadLetterSuite) TestAddRejectsValuesAboveBigint() {
	dlq := s.newDeadLetter()
	huge := uint64(math.MaxInt64) + 1

	for name, task := range map[string]*BytesTask{
		"id":  {id: huge, seq: 1, typeName: testType},
		"seq": {id: 1, seq: huge, typeName: testType},
	} {
		s.Run(name, func() {
			s.Error(dlq.Add(s.base.ctx, task, errors.New("boom")))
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

	s.Require().NoError(a.Add(ctx, echoTask(1, 1, taskqueue.PriorityNormal, "a"), errors.New("a")))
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
