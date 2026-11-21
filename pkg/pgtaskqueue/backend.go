package pgtaskqueue

import (
	"context"
	"errors"
	"fmt"
	"math"
	"time"

	"github.com/barnowlsnest/go-asynctasklib/v2/pkg/taskqueue"
	"github.com/barnowlsnest/pgqs-harness/v2/postgres"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

const (
	tasksTable          = "taskqueue_tasks"
	pgUniqueViolation   = "23505"
	orderPriorityClause = "priority DESC, seq ASC"
	orderFIFOClause     = "seq ASC"
)

// Backend is a PostgreSQL implementation of taskqueue.Backend. Claims use
// SELECT ... FOR UPDATE SKIP LOCKED, so any number of Backends (in any number
// of processes) may share one queue. Leases are time-based: no connection is
// held while a task runs.
//
// All lease deadlines are computed and compared with the database clock
// (now()), so clock skew between worker nodes cannot strand leases.
type Backend struct {
	pool     *postgres.DBPool
	queue    string
	registry *Registry

	enqueueSQL string
	claimSQL   string
	ackSQL     string
	requeueSQL string
	dropSQL    string
	reapSQL    string
	lenSQL     string
}

var _ taskqueue.Backend = (*Backend)(nil)

// NewBackend creates a Backend storing tasks in schema.taskqueue_tasks. The
// schema is required and must already be migrated (see database.RollOut).
func NewBackend(pool *postgres.DBPool, schema string, opts ...Option) (*Backend, error) {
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

	order := orderPriorityClause
	if cfg.mode == taskqueue.ModeFIFO {
		order = orderFIFOClause
	}
	table := pgx.Identifier{schema, tasksTable}.Sanitize()

	return &Backend{
		pool:     pool,
		queue:    cfg.queueName,
		registry: cfg.registry,

		enqueueSQL: `INSERT INTO ` + table + ` (queue_name, id, seq, priority, type, payload)
			VALUES ($1, $2, $3, $4, $5, $6)`,
		claimSQL: `UPDATE ` + table + `
			SET lease_token = $2,
				lease_deadline = now() + make_interval(secs => $3::float8),
				attempt = attempt + 1
			WHERE (queue_name, id) IN (
				SELECT queue_name, id FROM ` + table + `
				WHERE queue_name = $1 AND lease_token IS NULL
				ORDER BY ` + order + `
				FOR UPDATE SKIP LOCKED
				LIMIT 1
			)
			RETURNING id, seq, priority, type, payload, attempt, lease_deadline`,
		ackSQL:     `DELETE FROM ` + table + ` WHERE queue_name = $1 AND lease_token = $2`,
		requeueSQL: `UPDATE ` + table + ` SET lease_token = NULL, lease_deadline = NULL WHERE queue_name = $1 AND lease_token = $2`,
		dropSQL:    `DELETE FROM ` + table + ` WHERE queue_name = $1 AND lease_token = $2`,
		reapSQL: `SELECT id, seq, priority, type, payload, attempt, lease_token, lease_deadline
			FROM ` + table + `
			WHERE queue_name = $1 AND lease_token IS NOT NULL AND lease_deadline <= now()
			ORDER BY lease_deadline, id`,
		lenSQL: `SELECT count(*) FROM ` + table + ` WHERE queue_name = $1 AND lease_token IS NULL`,
	}, nil
}

// Enqueue stores task as ready to claim. The task must implement DurableTask.
// Enqueueing an id that already exists in the queue returns an error wrapping
// the PostgreSQL unique violation.
func (b *Backend) Enqueue(ctx context.Context, task taskqueue.Task) error {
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

	_, err = b.pool.Exec(ctx, b.enqueueSQL, b.queue, id, seq, priority, durable.Type(), payload)
	if err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == pgUniqueViolation {
			return fmt.Errorf("pgtaskqueue: duplicate task id %d in queue %q: %w", durable.ID(), b.queue, err)
		}
		return fmt.Errorf("pgtaskqueue: enqueue: %w", err)
	}
	return nil
}

// Claim leases the next ready task in a single UPDATE ... RETURNING statement
// (SKIP LOCKED), incrementing its attempt. When the task type has no
// registered codec the error is returned and the row stays leased, so it
// becomes reapable after the visibility window instead of being lost.
func (b *Backend) Claim(ctx context.Context, visibility time.Duration) (taskqueue.Lease, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	token := uuid.NewString()
	var (
		id, seq, priority int64
		typeName          string
		payload           []byte
		attempt           int
		deadline          time.Time
	)
	err := b.pool.QueryRow(ctx, b.claimSQL, b.queue, token, visibility.Seconds()).
		Scan(&id, &seq, &priority, &typeName, &payload, &attempt, &deadline)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, taskqueue.ErrQueueEmpty
	}
	if err != nil {
		return nil, fmt.Errorf("pgtaskqueue: claim: %w", err)
	}

	task, err := b.hydrate(typeName, id, seq, priority, payload)
	if err != nil {
		return nil, fmt.Errorf("pgtaskqueue: claim: task %d left leased: %w", id, err)
	}
	return &lease{token: token, task: task, attempt: attempt, deadline: deadline}, nil
}

// Ack permanently removes the leased task.
func (b *Backend) Ack(ctx context.Context, token string) error {
	return b.release(ctx, b.ackSQL, token, "ack")
}

// Nack releases the lease. With requeue the task becomes claimable again and
// keeps its attempt count; otherwise it is deleted.
func (b *Backend) Nack(ctx context.Context, token string, requeue bool) error {
	if requeue {
		return b.release(ctx, b.requeueSQL, token, "nack")
	}
	return b.release(ctx, b.dropSQL, token, "nack")
}

func (b *Backend) release(ctx context.Context, sql, token, op string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	tag, err := b.pool.Exec(ctx, sql, b.queue, token)
	if err != nil {
		return fmt.Errorf("pgtaskqueue: %s: %w", op, err)
	}
	if tag.RowsAffected() == 0 {
		return taskqueue.ErrLeaseNotFound
	}
	return nil
}

// ReapExpired returns leases whose deadline has passed according to the
// database clock, without modifying them. The now argument is ignored on
// purpose: comparing against the DB clock keeps all nodes consistent.
//
// A row whose task cannot be decoded (unregistered type or codec failure) does
// not fail the call. It is returned as a lease whose task is a raw DurableTask
// envelope preserving the stored id, seq, priority, type and payload, and whose
// Do returns an error wrapping ErrUnknownType. This lets the queue requeue or
// dead-letter it like any other expired lease without blocking the rest.
func (b *Backend) ReapExpired(ctx context.Context, _ time.Time) ([]taskqueue.Lease, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	rows, err := b.pool.Query(ctx, b.reapSQL, b.queue)
	if err != nil {
		return nil, fmt.Errorf("pgtaskqueue: reap: %w", err)
	}
	defer rows.Close()

	var expired []taskqueue.Lease
	for rows.Next() {
		var (
			id, seq, priority int64
			typeName, token   string
			payload           []byte
			attempt           int
			deadline          time.Time
		)
		if err := rows.Scan(&id, &seq, &priority, &typeName, &payload, &attempt, &token, &deadline); err != nil {
			return nil, fmt.Errorf("pgtaskqueue: reap: %w", err)
		}
		var task taskqueue.Task
		hydrated, hydrateErr := b.hydrate(typeName, id, seq, priority, payload)
		if hydrateErr != nil {
			// Never abort the pass: upstream discards the whole sweep on error,
			// which would strand every other expired lease. Hand back the raw
			// stored form so the queue's retry / dead-letter policy still applies.
			task = newEnvelope(toUint64(id), toUint64(seq), taskqueue.Priority(toUint64(priority)),
				typeName, payload, hydrateErr)
		} else {
			task = hydrated
		}
		expired = append(expired, &lease{token: token, task: task, attempt: attempt, deadline: deadline})
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("pgtaskqueue: reap: %w", err)
	}
	return expired, nil
}

// Len reports the number of ready (unleased) tasks in the queue.
func (b *Backend) Len(ctx context.Context) (int, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}

	var count int
	if err := b.pool.QueryRow(ctx, b.lenSQL, b.queue).Scan(&count); err != nil {
		return 0, fmt.Errorf("pgtaskqueue: len: %w", err)
	}
	return count, nil
}

func (b *Backend) hydrate(typeName string, id, seq, priority int64, payload []byte) (DurableTask, error) {
	return b.registry.Unmarshal(typeName, toUint64(id), toUint64(seq), taskqueue.Priority(toUint64(priority)), payload)
}

// toUint64 reverses toInt64. Stored bigint columns only ever hold values that
// passed toInt64 on Enqueue, so they are non-negative.
func toUint64(v int64) uint64 {
	return uint64(v) //nolint:gosec // G115: non-negative by construction
}

func toInt64(v uint64) (int64, error) {
	if v > math.MaxInt64 {
		return 0, fmt.Errorf("value %d overflows bigint", v)
	}
	return int64(v), nil
}

// lease is the PostgreSQL-backed taskqueue.Lease.
type lease struct {
	token    string
	task     taskqueue.Task
	attempt  int
	deadline time.Time
}

func (l *lease) Token() string        { return l.token }
func (l *lease) Task() taskqueue.Task { return l.task }
func (l *lease) Attempt() int         { return l.attempt }
func (l *lease) Deadline() time.Time  { return l.deadline }
