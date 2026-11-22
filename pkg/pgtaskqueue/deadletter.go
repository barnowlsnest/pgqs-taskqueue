package pgtaskqueue

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/barnowlsnest/go-asynctasklib/v2/pkg/taskqueue"
	"github.com/barnowlsnest/pgqs-harness/v2/postgres"
	"github.com/jackc/pgx/v5"
)

const deadLettersTable = "taskqueue_dead_letters"

// DeadLetter is a PostgreSQL implementation of taskqueue.DeadLetter storing
// rows in schema.taskqueue_dead_letters, scoped by queue name. Reasons are
// persisted as text, so listed reasons are plain errors carrying the original
// message rather than the original error values.
type DeadLetter struct {
	pool     *postgres.DBPool
	queue    string
	registry *Registry

	addSQL    string
	listSQL   string
	removeSQL string
	lenSQL    string
}

var _ taskqueue.DeadLetter = (*DeadLetter)(nil)

// NewDeadLetter creates a DeadLetter storing tasks in
// schema.taskqueue_dead_letters. The schema is required and must already be
// migrated (see database.RollOut). It shares WithQueueName and WithRegistry
// with NewBackend; WithMode is accepted but ignored.
func NewDeadLetter(pool *postgres.DBPool, schema string, opts ...Option) (*DeadLetter, error) {
	if schema == "" {
		return nil, ErrEmptySchema
	}
	if pool == nil {
		return nil, errors.New("pgtaskqueue: pool is nil")
	}

	cfg := defaultConfig()
	for _, opt := range opts {
		if err := opt(&cfg); err != nil {
			return nil, err
		}
	}
	if cfg.registry == nil {
		return nil, errors.New("pgtaskqueue: registry is required (use WithRegistry)")
	}

	table := pgx.Identifier{schema, deadLettersTable}.Sanitize()
	tasks := pgx.Identifier{schema, tasksTable}.Sanitize()

	return &DeadLetter{
		pool:     pool,
		queue:    cfg.queueName,
		registry: cfg.registry,

		// attempts is read from the task row, which still exists because
		// taskqueue.Queue adds to the DLQ before dropping it from the backend.
		addSQL: `INSERT INTO ` + table + ` (queue_name, id, seq, priority, type, payload, reason, attempts)
			VALUES ($1, $2, $3, $4, $5, $6, $7,
				COALESCE((SELECT attempt FROM ` + tasks + ` WHERE queue_name = $1 AND id = $2), 0))
			ON CONFLICT (queue_name, id) DO UPDATE SET
				seq = EXCLUDED.seq,
				priority = EXCLUDED.priority,
				type = EXCLUDED.type,
				payload = EXCLUDED.payload,
				reason = EXCLUDED.reason,
				attempts = EXCLUDED.attempts,
				dead_at = now()`,
		listSQL: `SELECT id, seq, priority, type, payload, reason, attempts, dead_at
			FROM ` + table + `
			WHERE queue_name = $1
			ORDER BY dead_at, id
			LIMIT $2`,
		removeSQL: `DELETE FROM ` + table + ` WHERE queue_name = $1 AND id = $2`,
		lenSQL:    `SELECT count(*) FROM ` + table + ` WHERE queue_name = $1`,
	}, nil
}

// Add stores task with the failure reason, overwriting any existing entry for
// the same id in the queue. The task must implement DurableTask. A nil reason
// is stored as the empty string. Attempts is copied from the task's row in the
// backend table; it is 0 when no such row exists (e.g. Add called directly).
// Ids, seqs and priorities above math.MaxInt64 are rejected (bigint storage).
func (d *DeadLetter) Add(ctx context.Context, task taskqueue.Task, reason error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if task == nil {
		return taskqueue.ErrTaskNil
	}
	durable, ok := task.(DurableTask)
	if !ok {
		return fmt.Errorf("%w: %T", ErrNotDurable, task)
	}

	id, err := toInt64(durable.ID())
	if err != nil {
		return fmt.Errorf("pgtaskqueue: task id: %w", err)
	}
	seq, err := toInt64(durable.Seq())
	if err != nil {
		return fmt.Errorf("pgtaskqueue: task seq: %w", err)
	}
	priority, err := toInt64(uint64(durable.Priority()))
	if err != nil {
		return fmt.Errorf("pgtaskqueue: task priority: %w", err)
	}
	payload := durable.Payload()
	if payload == nil {
		payload = []byte{} // payload is NOT NULL; nil would encode as NULL
	}
	text := ""
	if reason != nil {
		text = reason.Error()
	}

	_, err = d.pool.Exec(ctx, d.addSQL, d.queue, id, seq, priority, durable.Type(), payload, text)
	if err != nil {
		return fmt.Errorf("pgtaskqueue: dead-letter add: %w", err)
	}
	return nil
}

// List returns up to limit dead tasks, oldest first (limit <= 0 returns all),
// rebuilt through the registry. A row that cannot be decoded (unregistered type
// or codec failure) does not fail the listing: it is returned as a raw
// DurableTask envelope with the stored id, seq, priority, type and payload, whose
// Do returns an error wrapping ErrUnknownType. Redrive can therefore still
// re-enqueue the original bytes.
func (d *DeadLetter) List(ctx context.Context, limit int) ([]taskqueue.DeadTask, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	var rowLimit *int // nil binds as NULL, which LIMIT treats as no limit
	if limit > 0 {
		rowLimit = &limit
	}
	rows, err := d.pool.Query(ctx, d.listSQL, d.queue, rowLimit)
	if err != nil {
		return nil, fmt.Errorf("pgtaskqueue: dead-letter list: %w", err)
	}
	defer rows.Close()

	listed := []taskqueue.DeadTask{}
	for rows.Next() {
		var (
			id, seq          uint64
			priority         taskqueue.Priority
			typeName, reason string
			payload          []byte
			attempts         int
			deadAt           time.Time
		)
		if err := rows.Scan(&id, &seq, &priority, &typeName, &payload, &reason, &attempts, &deadAt); err != nil {
			return nil, fmt.Errorf("pgtaskqueue: dead-letter list: %w", err)
		}
		// Keep listing (and Redrive) usable: expose the raw stored bytes.
		task := decodeOrEnvelope(d.registry, id, seq, priority, typeName, payload)
		listed = append(listed, taskqueue.DeadTask{
			Task:     task,
			Reason:   errors.New(reason),
			Attempts: attempts,
			DeadAt:   deadAt,
		})
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("pgtaskqueue: dead-letter list: %w", err)
	}
	return listed, nil
}

// Remove deletes the dead task with id from the queue. A missing id is not an
// error.
func (d *DeadLetter) Remove(ctx context.Context, id uint64) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	key, err := toInt64(id)
	if err != nil {
		return fmt.Errorf("pgtaskqueue: task id: %w", err)
	}
	if _, err := d.pool.Exec(ctx, d.removeSQL, d.queue, key); err != nil {
		return fmt.Errorf("pgtaskqueue: dead-letter remove: %w", err)
	}
	return nil
}

// Len reports the number of dead tasks in the queue.
func (d *DeadLetter) Len(ctx context.Context) (int, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}

	var count int
	if err := d.pool.QueryRow(ctx, d.lenSQL, d.queue).Scan(&count); err != nil {
		return 0, fmt.Errorf("pgtaskqueue: dead-letter len: %w", err)
	}
	return count, nil
}
