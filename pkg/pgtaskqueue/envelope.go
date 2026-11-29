package pgtaskqueue

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"

	"github.com/barnowlsnest/go-asynctasklib/v2/pkg/taskqueue"
)

// envelope is the raw stored form of a task whose type has no registered
// codec (or whose codec failed to decode the payload). It preserves the
// persisted id, seq, priority, type and payload bytes unchanged so the queue
// can still apply its retry / dead-letter policy and so Redrive can re-enqueue
// the original bytes. Executing it always fails with ErrUnknownType.
type envelope struct {
	id       uint64
	seq      uint64
	priority taskqueue.Priority
	typeName string
	payload  []byte
	cause    error
}

var _ DurableTask = (*envelope)(nil)

func newEnvelope(
	id, seq uint64,
	priority taskqueue.Priority,
	typeName string,
	payload []byte,
	cause error,
) *envelope {
	return &envelope{id: id, seq: seq, priority: priority, typeName: typeName, payload: payload, cause: cause}
}

// errNilTask is the decode failure recorded when a codec reports success but
// returns no task.
var errNilTask = errors.New("pgtaskqueue: codec returned a nil task")

// decodeOrEnvelope rebuilds a stored row through its registered codec. When
// that fails it returns the raw envelope instead of an error, so callers never
// abort on a row this process cannot decode. A nil task from a codec counts as
// a failure: handed to a worker it would panic in Do, and taskqueue.Queue
// cannot dead-letter it through DeadLetter.Add.
func decodeOrEnvelope(
	registry *Registry,
	id, seq uint64,
	priority taskqueue.Priority,
	typeName string,
	payload []byte,
) DurableTask {
	task, err := registry.Unmarshal(typeName, id, seq, priority, payload)
	if err == nil && isNil(task) {
		err = errNilTask
	}
	if err != nil {
		return newEnvelope(id, seq, priority, typeName, payload, err)
	}
	return task
}

// isNil also catches a nil pointer (or other nil reference) wrapped in an
// interface, which a plain == nil comparison does not.
func isNil(value any) bool {
	if value == nil {
		return true
	}
	v := reflect.ValueOf(value)
	switch v.Kind() {
	case reflect.Pointer, reflect.Map, reflect.Slice, reflect.Func, reflect.Chan, reflect.Interface:
		return v.IsNil()
	default:
		return false
	}
}

// Do always fails: the task cannot be decoded by this process.
func (e *envelope) Do(context.Context) error {
	if errors.Is(e.cause, ErrUnknownType) {
		return fmt.Errorf("task %d: %w", e.id, e.cause)
	}
	return fmt.Errorf("%w: %q (task %d): %w", ErrUnknownType, e.typeName, e.id, e.cause)
}

func (e *envelope) ID() uint64                   { return e.id }
func (e *envelope) Seq() uint64                  { return e.seq }
func (e *envelope) Priority() taskqueue.Priority { return e.priority }
func (e *envelope) Type() string                 { return e.typeName }

// Payload returns a copy, so a caller cannot change the bytes Redrive would
// re-enqueue.
func (e *envelope) Payload() []byte { return slices.Clone(e.payload) }
