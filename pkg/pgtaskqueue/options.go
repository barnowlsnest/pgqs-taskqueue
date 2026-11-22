package pgtaskqueue

import (
	"errors"
	"fmt"

	"github.com/barnowlsnest/go-asynctasklib/v2/pkg/taskqueue"
)

const defaultQueueName = "default"

// Option configures a Backend or DeadLetter. WithQueueName and WithRegistry
// apply to both; WithMode only affects Backend and is ignored by DeadLetter.
type Option func(*config) error

type config struct {
	queueName string
	mode      taskqueue.Mode
	registry  *Registry
}

func defaultConfig() config {
	return config{
		queueName: defaultQueueName,
		mode:      taskqueue.ModePriority,
	}
}

// WithQueueName sets the logical queue name rows are scoped to within the
// schema. The default is "default".
func WithQueueName(name string) Option {
	return func(c *config) error {
		if name == "" {
			return errors.New("pgtaskqueue: queue name is empty")
		}
		c.queueName = name
		return nil
	}
}

// WithMode sets the claim ordering discipline. The default is
// taskqueue.ModePriority. It only affects Backend; DeadLetter ignores it.
func WithMode(mode taskqueue.Mode) Option {
	return func(c *config) error {
		switch mode {
		case taskqueue.ModePriority, taskqueue.ModeFIFO:
			c.mode = mode
			return nil
		default:
			return fmt.Errorf("pgtaskqueue: unknown mode %d", mode)
		}
	}
}

// WithRegistry sets the codec registry used to rebuild claimed or listed
// tasks. It is required by both Backend and DeadLetter.
func WithRegistry(registry *Registry) Option {
	return func(c *config) error {
		if registry == nil {
			return errors.New("pgtaskqueue: registry is nil")
		}
		c.registry = registry
		return nil
	}
}
