package pgtaskqueue

import "github.com/barnowlsnest/go-asynctasklib/v2/pkg/taskqueue"

// DurableTask is a task that can be persisted and reconstructed.
type DurableTask interface {
	taskqueue.Task
	Type() string
	Payload() []byte
}

// Codec reconstructs durable tasks of one registered type.
type Codec interface {
	Type() string
	Unmarshal(id, seq uint64, priority taskqueue.Priority, payload []byte) (DurableTask, error)
}
