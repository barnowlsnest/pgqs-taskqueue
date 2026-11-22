package pgtaskqueue

import (
	"errors"
	"fmt"

	"github.com/barnowlsnest/go-asynctasklib/v2/pkg/taskqueue"
)

// Registry maps persisted task type names to their codecs. It is not safe for
// concurrent use: register every codec before any Backend or DeadLetter using
// it starts claiming, reaping or listing.
type Registry struct {
	codecs map[string]Codec
}

// NewRegistry creates an empty codec registry.
func NewRegistry() *Registry {
	return &Registry{codecs: make(map[string]Codec)}
}

// Register adds a codec for its declared task type.
func (r *Registry) Register(codec Codec) error {
	if codec == nil {
		return errors.New("pgtaskqueue: codec is nil")
	}

	typeName := codec.Type()
	if typeName == "" {
		return errors.New("pgtaskqueue: codec type is empty")
	}
	if _, exists := r.codecs[typeName]; exists {
		return fmt.Errorf("pgtaskqueue: codec type %q already registered", typeName)
	}

	// Registry is exported, so a zero value may reach here without NewRegistry.
	if r.codecs == nil {
		r.codecs = make(map[string]Codec)
	}
	r.codecs[typeName] = codec
	return nil
}

// Unmarshal reconstructs a durable task using the codec registered for typeName.
func (r *Registry) Unmarshal(
	typeName string,
	id, seq uint64,
	priority taskqueue.Priority,
	payload []byte,
) (DurableTask, error) {
	codec, exists := r.codecs[typeName]
	if !exists {
		return nil, fmt.Errorf("%w: %q", ErrUnknownType, typeName)
	}

	return codec.Unmarshal(id, seq, priority, payload)
}
