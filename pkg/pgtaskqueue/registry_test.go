package pgtaskqueue

import (
	"context"
	"errors"
	"testing"

	"github.com/barnowlsnest/go-asynctasklib/v2/pkg/taskqueue"
	"github.com/stretchr/testify/suite"
)

type BytesTask struct {
	id       uint64
	seq      uint64
	priority taskqueue.Priority
	typeName string
	payload  []byte
}

func (t *BytesTask) Do(context.Context) error     { return nil }
func (t *BytesTask) ID() uint64                   { return t.id }
func (t *BytesTask) Seq() uint64                  { return t.seq }
func (t *BytesTask) Priority() taskqueue.Priority { return t.priority }
func (t *BytesTask) Type() string                 { return t.typeName }
func (t *BytesTask) Payload() []byte              { return t.payload }

type bytesCodec struct {
	typeName string
}

func (c bytesCodec) Type() string { return c.typeName }

func (c bytesCodec) Unmarshal(
	id, seq uint64,
	priority taskqueue.Priority,
	payload []byte,
) (DurableTask, error) {
	return &BytesTask{
		id:       id,
		seq:      seq,
		priority: priority,
		typeName: c.typeName,
		payload:  payload,
	}, nil
}

type RegistrySuite struct {
	suite.Suite
	registry *Registry
}

func TestRegistrySuite(t *testing.T) {
	suite.Run(t, new(RegistrySuite))
}

func (s *RegistrySuite) SetupTest() {
	s.registry = NewRegistry()
}

func (s *RegistrySuite) TestRegisterAndUnmarshalRoundTrip() {
	payload := []byte("hi")
	s.Require().NoError(s.registry.Register(bytesCodec{typeName: "echo"}))

	task, err := s.registry.Unmarshal("echo", 11, 23, taskqueue.PriorityHigh, payload)

	s.Require().NoError(err)
	s.Equal("echo", task.Type())
	s.Equal(payload, task.Payload())
	s.Equal(uint64(11), task.ID())
	s.Equal(uint64(23), task.Seq())
	s.Equal(taskqueue.PriorityHigh, task.Priority())
}

func (s *RegistrySuite) TestUnknownType() {
	task, err := s.registry.Unmarshal("missing", 1, 2, taskqueue.PriorityNormal, nil)

	s.Nil(task)
	s.True(errors.Is(err, ErrUnknownType))
}

func (s *RegistrySuite) TestDuplicateRegister() {
	codec := bytesCodec{typeName: "echo"}
	s.Require().NoError(s.registry.Register(codec))

	err := s.registry.Register(codec)

	s.Error(err)
}

func (s *RegistrySuite) TestZeroValueRegister() {
	var registry Registry

	s.Require().NoError(registry.Register(bytesCodec{typeName: "echo"}))

	task, err := registry.Unmarshal("echo", 1, 2, taskqueue.PriorityNormal, nil)
	s.Require().NoError(err)
	s.Equal("echo", task.Type())
}

func (s *RegistrySuite) TestEmptyTypeRegister() {
	err := s.registry.Register(bytesCodec{})

	s.Error(err)
}

var (
	_ DurableTask = (*BytesTask)(nil)
	_ Codec       = bytesCodec{}
)
