package pgtaskqueue

import "errors"

var (
	// ErrNotDurable indicates that a task does not satisfy DurableTask.
	ErrNotDurable = errors.New("pgtaskqueue: task is not durable")
	// ErrUnknownType indicates that no codec is registered for a task type.
	ErrUnknownType = errors.New("pgtaskqueue: unknown task type")
	// ErrEmptySchema indicates that a required PostgreSQL schema was omitted.
	ErrEmptySchema = errors.New("pgtaskqueue: schema is empty")
)
