package pgtaskqueue

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/barnowlsnest/go-asynctasklib/v2/pkg/taskqueue"
	"github.com/barnowlsnest/pgqs-harness/v2/postgres"
	"github.com/doug-martin/goqu/v9"
	"github.com/doug-martin/goqu/v9/exp"
)

const (
	deadLettersTable = "dead_letters"

	colReason   = "reason"
	colAttempts = "attempts"
	colDeadAt   = "dead_at"
)

// DeadLetter is a PostgreSQL implementation of taskqueue.DeadLetter storing
// rows in schema.dead_letters, scoped by queue name. Reasons are
// persisted as text, so listed reasons are plain errors carrying the original
// message rather than the original error values.
type DeadLetter struct {
	pool     *postgres.DBPool
	queue    string
	registry *Registry
	table    exp.IdentifierExpression
	tasks    exp.IdentifierExpression
}

var _ taskqueue.DeadLetter = (*DeadLetter)(nil)

// NewDeadLetter creates a DeadLetter storing tasks in
// schema.dead_letters. The schema is required and must already be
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

	return &DeadLetter{
		pool:     pool,
		queue:    cfg.queueName,
		registry: cfg.registry,
		table:    goqu.S(schema).Table(deadLettersTable),
		tasks:    goqu.S(schema).Table(tasksTable),
	}, nil
}

// inQueue scopes a statement to this dead-letter store's queue.
func (d *DeadLetter) inQueue() exp.BooleanExpression {
	return goqu.C(colQueueName).Eq(d.queue)
}

// Add stores task with the failure reason, overwriting any existing entry for
// the same id in the queue. The task must implement DurableTask. A nil reason
// is stored as the empty string. Attempts is copied from the task's row in the
// backend table. When no such row exists (it was already acked or
// dead-lettered by another settler) Add writes nothing and returns nil.
// Ids, seqs and priorities above math.MaxInt64 are rejected by pgx (bigint storage).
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

	payload := durable.Payload()
	if payload == nil {
		payload = []byte{} // payload is NOT NULL; nil would encode as NULL
	}
	text := ""
	if reason != nil {
		text = reason.Error()
	}

	// Inserting only while the task row exists makes the row the arbiter
	// between concurrent settlers: taskqueue.Queue adds to the DLQ before
	// dropping the row, so a second reaper or a reaper racing a worker's Ack
	// finds no row and writes nothing instead of a bogus entry. The selected
	// parameters are cast because INSERT ... SELECT cannot infer their types.
	row := goqu.T("t")
	fromTask := postgres.SQL().From(d.tasks.As("t")).
		Select(
			goqu.V(d.queue),
			goqu.Cast(goqu.V(durable.ID()), "bigint"),
			goqu.Cast(goqu.V(durable.Seq()), "bigint"),
			goqu.Cast(goqu.V(durable.Priority()), "bigint"),
			goqu.Cast(goqu.V(durable.Type()), "text"),
			goqu.Cast(goqu.V(payload), "bytea"),
			goqu.Cast(goqu.V(text), "text"),
			row.Col(colAttempt),
		).
		Where(row.Col(colQueueName).Eq(d.queue), row.Col(colID).Eq(durable.ID()))
	excluded := goqu.T("excluded")
	sql, args, err := build("dead-letter add", postgres.SQL().Insert(d.table).
		Cols(colQueueName, colID, colSeq, colPriority, colType, colPayload, colReason, colAttempts).
		FromQuery(fromTask).
		OnConflict(goqu.DoUpdate(colQueueName+", "+colID, goqu.Record{
			colSeq:      excluded.Col(colSeq),
			colPriority: excluded.Col(colPriority),
			colType:     excluded.Col(colType),
			colPayload:  excluded.Col(colPayload),
			colReason:   excluded.Col(colReason),
			colAttempts: excluded.Col(colAttempts),
			colDeadAt:   goqu.L("now()"),
		})).
		Prepared(true))
	if err != nil {
		return err
	}

	if _, err := d.pool.Exec(ctx, sql, args...); err != nil {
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

	query := postgres.SQL().From(d.table).
		Select(colID, colSeq, colPriority, colType, colPayload, colReason, colAttempts, colDeadAt).
		Where(d.inQueue()).
		Order(goqu.C(colDeadAt).Asc(), goqu.C(colID).Asc())
	if limit > 0 {
		query = query.Limit(uint(limit))
	}
	sql, args, err := build("dead-letter list", query.Prepared(true))
	if err != nil {
		return nil, err
	}

	rows, err := d.pool.Query(ctx, sql, args...)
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
	sql, args, err := build("dead-letter remove", postgres.SQL().Delete(d.table).
		Where(d.inQueue(), goqu.C(colID).Eq(id)).
		Prepared(true))
	if err != nil {
		return err
	}

	if _, err := d.pool.Exec(ctx, sql, args...); err != nil {
		return fmt.Errorf("pgtaskqueue: dead-letter remove: %w", err)
	}
	return nil
}

// Len reports the number of dead tasks in the queue.
func (d *DeadLetter) Len(ctx context.Context) (int, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}

	sql, args, err := build("dead-letter len", postgres.SQL().From(d.table).
		Select(goqu.COUNT(goqu.Star())).
		Where(d.inQueue()).
		Prepared(true))
	if err != nil {
		return 0, err
	}

	var count int
	if err := d.pool.QueryRow(ctx, sql, args...).Scan(&count); err != nil {
		return 0, fmt.Errorf("pgtaskqueue: dead-letter len: %w", err)
	}
	return count, nil
}
