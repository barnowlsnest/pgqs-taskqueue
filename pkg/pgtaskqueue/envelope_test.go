package pgtaskqueue

import (
	"context"
	"errors"
	"testing"

	"github.com/barnowlsnest/go-asynctasklib/v2/pkg/taskqueue"
	"github.com/stretchr/testify/suite"
)

// nilCodec reports success without a usable task.
type nilCodec struct {
	task DurableTask
}

func (nilCodec) Type() string { return testType }

func (c nilCodec) Unmarshal(uint64, uint64, taskqueue.Priority, []byte) (DurableTask, error) {
	return c.task, nil
}

type EnvelopeSuite struct {
	suite.Suite
}

func TestEnvelopeSuite(t *testing.T) {
	suite.Run(t, new(EnvelopeSuite))
}

// A codec returning a nil task with a nil error must not hand the worker a
// task that panics in Do: the row is kept as a raw envelope instead.
func (s *EnvelopeSuite) TestNilTaskFromCodecBecomesEnvelope() {
	cases := []struct {
		name string
		task DurableTask
	}{
		{name: "nil interface", task: nil},
		{name: "nil pointer", task: (*BytesTask)(nil)},
	}
	for _, tc := range cases {
		s.Run(tc.name, func() {
			registry := NewRegistry()
			s.Require().NoError(registry.Register(nilCodec{task: tc.task}))

			task := decodeOrEnvelope(registry, 7, 3, taskqueue.PriorityHigh, testType, []byte("raw"))

			raw, ok := task.(*envelope)
			s.Require().True(ok, "expected an envelope, got %T", task)
			s.Equal(uint64(7), raw.ID())
			s.Equal(uint64(3), raw.Seq())
			s.Equal(taskqueue.PriorityHigh, raw.Priority())
			s.Equal(testType, raw.Type())
			s.Equal([]byte("raw"), raw.Payload())

			err := raw.Do(context.Background())
			s.ErrorIs(err, ErrUnknownType)
			s.ErrorIs(err, errNilTask)
		})
	}
}

// Redrive re-enqueues the envelope's payload, so callers must not be able to
// change it through the slice Payload returns.
func (s *EnvelopeSuite) TestPayloadIsACopy() {
	raw := newEnvelope(1, 2, taskqueue.PriorityNormal, testType, []byte("raw"), ErrUnknownType)

	raw.Payload()[0] = 'X'

	s.Equal([]byte("raw"), raw.Payload())
}

func (s *EnvelopeSuite) TestDecodedTaskIsReturned() {
	registry := NewRegistry()
	s.Require().NoError(registry.Register(bytesCodec{typeName: testType}))

	task := decodeOrEnvelope(registry, 1, 2, taskqueue.PriorityNormal, testType, []byte("x"))

	_, ok := task.(*BytesTask)
	s.True(ok, "expected the codec's task, got %T", task)
}

func (s *EnvelopeSuite) TestReasonText() {
	cases := []struct {
		name     string
		reason   error
		expected string
	}{
		{name: "nil", reason: nil, expected: ""},
		{name: "plain", reason: errors.New("boom"), expected: "boom"},
		{name: "NUL bytes dropped", reason: errors.New("bo\x00om\x00"), expected: "boom"},
		{name: "invalid UTF-8 replaced", reason: errors.New("bad \xff\xfe byte"), expected: "bad � byte"},
		{name: "valid multibyte kept", reason: errors.New("échec ✗"), expected: "échec ✗"},
	}
	for _, tc := range cases {
		s.Run(tc.name, func() {
			s.Equal(tc.expected, reasonText(tc.reason))
		})
	}
}
