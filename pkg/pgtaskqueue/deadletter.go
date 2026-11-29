package pgtaskqueue

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/barnowlsnest/go-asynctasklib/v2/pkg/taskqueue"
	"github.com/barnowlsnest/pgqs-harness/v2/postgres"
	"github.com/doug-martin/goqu/v9"
	"github.com/doug-martin/goqu/v9/exp"
	"github.com/jackc/pgx/v5"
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
// message rather than the original error values. PostgreSQL text cannot hold
// NUL bytes or invalid UTF-8, so NUL bytes are dropped from the message and
// invalid byte sequences are replaced with U+FFFD before it is stored.
//
// It also implements taskqueue.LeaseMover: paired with a Backend on the same
// pool, schema and queue (see MovesFrom), MoveLease deletes the task's row
// from schema.task_queues and stores it here in one statement.
//
// It implements taskqueue.EntryRemover, so taskqueue.Queue.Redrive removes
// only the entry it re-enqueued and keeps one written by a newer death.
//
// The zero value is not usable; create a DeadLetter with NewDeadLetter.
type DeadLetter struct {
	pool     *postgres.DBPool
	queue    string
	registry *Registry
	table    exp.IdentifierExpression
	tasks    exp.IdentifierExpression
}

var (
	_ taskqueue.DeadLetter   = (*DeadLetter)(nil)
	_ taskqueue.LeaseMover   = (*DeadLetter)(nil)
	_ taskqueue.EntryRemover = (*DeadLetter)(nil)
)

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
// the same id in the queue. The task must implement DurableTask; a nil task,
// including a nil pointer, returns taskqueue.ErrTaskNil. A nil reason
// is stored as the empty string. Attempts is copied from the task's row in the
// backend table, which Add locks and rewrites unchanged in the same
// statement so that a concurrent late Ack fails (see addSQL). When no such row
// exists, or the row holds no lease, Add writes nothing and returns
// taskqueue.ErrLeaseNotFound, like MoveLease: the row was acked or
// dead-lettered by another settler.
//
// Add only works with a Backend on the same schema and queue name. With any
// other backend (a MemoryBackend, another schema or queue) Add never finds
// the row, taskqueue.Queue never releases it, and the reaper retries the
// dead-letter on every sweep without end.
//
// taskqueue.Queue calls Add only when this DeadLetter is not paired with its
// Backend (see MovesFrom); paired queues dead-letter through MoveLease. Add
// matches the row by queue and id, not by lease token, because it is not given
// the lease. Requiring a lease keeps a reaper holding a stale lease from
// dead-lettering a task that was redriven or requeued and now waits to be
// claimed; it can still dead-letter one that was redriven and claimed again.
// Pair the DeadLetter with its Backend (see MovesFrom) to avoid this:
// MoveLease matches the lease token.
//
// Ids, seqs and priorities above math.MaxInt64 are rejected by pgx (bigint storage).
func (d *DeadLetter) Add(ctx context.Context, task taskqueue.Task, reason error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if isNil(task) {
		return taskqueue.ErrTaskNil
	}
	durable, ok := task.(DurableTask)
	if !ok {
		return fmt.Errorf("%w: %T", ErrNotDurable, task)
	}

	sql, args, err := d.addSQL(durable, reason)
	if err != nil {
		return err
	}

	tag, err := d.pool.Exec(ctx, sql, args...)
	if err != nil {
		return fmt.Errorf("pgtaskqueue: dead-letter add: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return taskqueue.ErrLeaseNotFound
	}
	return nil
}

// addSQL builds Add's single statement: lock the task row, then copy it into
// the dead-letter table.
//
// Inserting only while the task row exists and is leased makes the row the
// arbiter between concurrent settlers: taskqueue.Queue adds to the DLQ before
// dropping the row, so a late second reaper finds no row, writes nothing and
// gets ErrLeaseNotFound.
//
// The CTE rewrites the row unchanged (an UPDATE, not SELECT ... FOR UPDATE)
// so that it creates a new row version. A worker's Ack that is already waiting
// on the row then re-checks its WHERE clause against that version once this
// statement commits; Ack compares the deadline with clock_timestamp(), which
// is re-evaluated at that point, sees the lease expired and deletes nothing.
// An Ack that commits first leaves no row, so this inserts nothing.
//
// The selected parameters are cast because INSERT ... SELECT cannot infer
// their types.
func (d *DeadLetter) addSQL(durable DurableTask, reason error) (sql string, args []any, err error) {
	payload := durable.Payload()
	if payload == nil {
		payload = []byte{} // payload is NOT NULL; nil would encode as NULL
	}
	text := reasonText(reason)

	const lockedCTE = "locked"
	touch := postgres.SQL().Update(d.tasks).
		Set(goqu.Record{colLeaseDeadline: goqu.C(colLeaseDeadline)}).
		Where(d.inQueue(), goqu.C(colID).Eq(durable.ID()), goqu.C(colLeaseToken).IsNotNull()).
		Returning(colAttempt)
	fromLocked := postgres.SQL().From(lockedCTE).
		Select(
			goqu.V(d.queue),
			goqu.Cast(goqu.V(durable.ID()), "bigint"),
			goqu.Cast(goqu.V(durable.Seq()), "bigint"),
			goqu.Cast(goqu.V(durable.Priority()), "bigint"),
			goqu.Cast(goqu.V(durable.Type()), "text"),
			goqu.Cast(goqu.V(payload), "bytea"),
			goqu.Cast(goqu.V(text), "text"),
			goqu.T(lockedCTE).Col(colAttempt),
		)
	return build("dead-letter add", postgres.SQL().Insert(d.table).
		With(lockedCTE, touch).
		Cols(deadLetterCols...).
		FromQuery(fromLocked).
		OnConflict(overwriteDeadLetter()).
		Prepared(true))
}

// reasonText renders reason for the reason column. Storing a NUL byte or
// invalid UTF-8 in text fails the whole statement, which would leave the task
// undead-lettered and lose the reason.
func reasonText(reason error) string {
	if reason == nil {
		return ""
	}
	return strings.ReplaceAll(strings.ToValidUTF8(reason.Error(), "\uFFFD"), "\x00", "")
}

// deadLetterCols lists the columns both dead-letter statements insert, in the
// order their SELECTs produce them.
var deadLetterCols = []any{colQueueName, colID, colSeq, colPriority, colType, colPayload, colReason, colAttempts}

// overwriteDeadLetter replaces an existing entry for the same queue and id,
// so a task that dies again after a redrive keeps only its latest death. The
// new dead_at is kept strictly later than the replaced one, even when now() has
// not moved, so RemoveEntry with an older listing never matches the newer death.
func overwriteDeadLetter() exp.ConflictExpression {
	excluded := goqu.T("excluded")
	current := goqu.T(deadLettersTable).Col(colDeadAt)
	return goqu.DoUpdate(colQueueName+", "+colID, goqu.Record{
		colSeq:      excluded.Col(colSeq),
		colPriority: excluded.Col(colPriority),
		colType:     excluded.Col(colType),
		colPayload:  excluded.Col(colPayload),
		colReason:   excluded.Col(colReason),
		colAttempts: excluded.Col(colAttempts),
		colDeadAt:   goqu.L("greatest(now(), ? + interval '1 microsecond')", current),
	})
}

// MovesFrom reports whether backend is a Backend on the same pool, schema and
// queue name, whose leases MoveLease can therefore move. taskqueue.New checks
// this once to decide whether to dead-letter through MoveLease.
func (d *DeadLetter) MovesFrom(backend taskqueue.Backend) bool {
	b, ok := backend.(*Backend)
	return ok && b != nil &&
		b.pool == d.pool &&
		b.queue == d.queue &&
		b.table.GetSchema() == d.tasks.GetSchema()
}

// MoveLease dead-letters the task holding lease's token in one statement: it
// deletes the task row matching the token and inserts what it deleted into
// the dead-letter table, overwriting any existing entry for the same id. The
// stored id, seq, priority, type, payload and attempt come from the row
// itself, so undecodable tasks keep their original bytes. A nil reason is
// stored as the empty string.
//
// When no row holds the token (it was acked, already moved, or the task was
// redriven under a new lease) nothing is stored and it returns
// taskqueue.ErrLeaseNotFound. Like Backend.Nack, it does not check the lease
// deadline, because the reaper moves expired leases through it.
func (d *DeadLetter) MoveLease(ctx context.Context, lease taskqueue.Lease, reason error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if isNil(lease) {
		return errors.New("pgtaskqueue: lease is nil")
	}

	sql, args, err := d.moveSQL(lease.Token(), reason)
	if err != nil {
		return err
	}

	var id uint64
	err = d.pool.QueryRow(ctx, sql, args...).Scan(&id)
	if errors.Is(err, pgx.ErrNoRows) {
		return taskqueue.ErrLeaseNotFound
	}
	if err != nil {
		return fmt.Errorf("pgtaskqueue: dead-letter move: %w", err)
	}
	return nil
}

// moveSQL builds MoveLease's statement. A concurrent Ack or second mover
// deleting the same row waits on its row lock and then finds it gone, so
// exactly one of them succeeds.
func (d *DeadLetter) moveSQL(token string, reason error) (sql string, args []any, err error) {
	text := reasonText(reason)

	const movedCTE = "moved"
	moved := goqu.T(movedCTE)
	remove := postgres.SQL().Delete(d.tasks).
		Where(d.inQueue(), goqu.C(colLeaseToken).Eq(token)).
		Returning(colQueueName, colID, colSeq, colPriority, colType, colPayload, colAttempt)
	fromMoved := postgres.SQL().From(movedCTE).
		Select(
			moved.Col(colQueueName),
			moved.Col(colID),
			moved.Col(colSeq),
			moved.Col(colPriority),
			moved.Col(colType),
			moved.Col(colPayload),
			goqu.Cast(goqu.V(text), "text"),
			moved.Col(colAttempt),
		)
	return build("dead-letter move", postgres.SQL().Insert(d.table).
		With(movedCTE, remove).
		Cols(deadLetterCols...).
		FromQuery(fromMoved).
		OnConflict(overwriteDeadLetter()).
		Returning(colID).
		Prepared(true))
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

// RemoveEntry deletes entry while it is still the stored entry for its task id
// in the queue, compared by DeadAt as List returned it. A newer death of the
// same task replaces the row and its dead_at, so it is kept. A missing or newer
// entry is not an error; a nil entry task returns taskqueue.ErrTaskNil.
func (d *DeadLetter) RemoveEntry(ctx context.Context, entry taskqueue.DeadTask) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if isNil(entry.Task) {
		return taskqueue.ErrTaskNil
	}
	sql, args, err := build("dead-letter remove entry", postgres.SQL().Delete(d.table).
		Where(d.inQueue(), goqu.C(colID).Eq(entry.Task.ID()), goqu.C(colDeadAt).Eq(entry.DeadAt)).
		Prepared(true))
	if err != nil {
		return err
	}

	if _, err := d.pool.Exec(ctx, sql, args...); err != nil {
		return fmt.Errorf("pgtaskqueue: dead-letter remove entry: %w", err)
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
