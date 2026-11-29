package pgtaskqueue

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/barnowlsnest/go-asynctasklib/v2/pkg/taskqueue"
	"github.com/barnowlsnest/pgqs-harness/v2/postgres"
	"github.com/doug-martin/goqu/v9"
	"github.com/doug-martin/goqu/v9/exp"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

const (
	tasksTable        = "task_queues"
	pgUniqueViolation = "23505"

	colQueueName     = "queue_name"
	colID            = "id"
	colSeq           = "seq"
	colPriority      = "priority"
	colType          = "type"
	colPayload       = "payload"
	colAttempt       = "attempt"
	colLeaseToken    = "lease_token"
	colLeaseDeadline = "lease_deadline"

	// reapBatchSize caps the expired leases loaded per sweep so a backlog
	// after an outage is drained over several sweeps instead of all at once.
	// Sweeps page through the backlog (see ReapExpired), so leases that keep
	// failing to settle cannot hide the ones behind them.
	reapBatchSize = 500

	// releaseTimeout bounds a Nack, which ignores its caller's cancellation
	// so that a canceled stream still releases its buffered claim.
	releaseTimeout = 5 * time.Second
)

// Backend is a PostgreSQL implementation of taskqueue.Backend. Claims use
// SELECT ... FOR UPDATE SKIP LOCKED, so any number of Backends (in any number
// of processes) may share one queue. Leases are time-based: no connection is
// held while a task runs.
//
// All lease deadlines are computed and compared with the database clock
// (now()), so clock skew between worker nodes cannot strand leases.
//
// The zero value is not usable; create a Backend with NewBackend.
type Backend struct {
	pool     *postgres.DBPool
	queue    string
	registry *Registry
	table    exp.IdentifierExpression
	order    []exp.OrderedExpression

	// reapMu serializes sweeps on this Backend, so two of them never read the
	// same cursor and return the same page.
	reapMu sync.Mutex
	// reapAfter is where the previous sweep stopped; nil starts from the
	// oldest expired lease.
	reapAfter *reapPosition
}

// reapPosition is the last lease a full sweep page returned, in sweep order.
type reapPosition struct {
	deadline time.Time
	id       uint64
}

var _ taskqueue.Backend = (*Backend)(nil)

// NewBackend creates a Backend storing tasks in schema.task_queues. The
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

	order := []exp.OrderedExpression{goqu.C(colPriority).Desc(), goqu.C(colSeq).Asc()}
	if cfg.mode == taskqueue.ModeFIFO {
		order = []exp.OrderedExpression{goqu.C(colSeq).Asc()}
	}

	return &Backend{
		pool:     pool,
		queue:    cfg.queueName,
		registry: cfg.registry,
		table:    goqu.S(schema).Table(tasksTable),
		order:    order,
	}, nil
}

// sqlBuilder is satisfied by every prepared goqu dataset.
type sqlBuilder interface {
	ToSQL() (string, []any, error)
}

// build renders a prepared goqu dataset, wrapping a build failure with op.
func build(op string, q sqlBuilder) (sql string, args []any, err error) {
	sql, args, err = q.ToSQL()
	if err != nil {
		return "", nil, fmt.Errorf("pgtaskqueue: %s: build query: %w", op, err)
	}
	return sql, args, nil
}

// inQueue scopes a statement to this backend's queue.
func (b *Backend) inQueue() exp.BooleanExpression {
	return goqu.C(colQueueName).Eq(b.queue)
}

// Enqueue stores task as ready to claim. The task must implement DurableTask;
// a nil task, including a nil pointer, returns taskqueue.ErrTaskNil.
// Enqueueing an id that already exists in the queue returns an error wrapping
// the PostgreSQL unique violation. Ids, seqs and priorities above
// math.MaxInt64 are rejected by pgx because they are stored as bigint.
func (b *Backend) Enqueue(ctx context.Context, task taskqueue.Task) error {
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

	payload := durable.Payload()
	if payload == nil {
		payload = []byte{} // payload is NOT NULL; nil would encode as NULL
	}

	sql, args, err := build("enqueue", postgres.SQL().Insert(b.table).Rows(goqu.Record{
		colQueueName: b.queue,
		colID:        durable.ID(),
		colSeq:       durable.Seq(),
		colPriority:  durable.Priority(),
		colType:      durable.Type(),
		colPayload:   payload,
	}).Prepared(true))
	if err != nil {
		return err
	}

	if _, err := b.pool.Exec(ctx, sql, args...); err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == pgUniqueViolation {
			return fmt.Errorf("pgtaskqueue: duplicate task id %d in queue %q: %w", durable.ID(), b.queue, err)
		}
		return fmt.Errorf("pgtaskqueue: enqueue: %w", err)
	}
	return nil
}

// Claim leases the next ready task in a single UPDATE ... RETURNING statement
// (SKIP LOCKED), incrementing its attempt. A visibility of zero or less is an
// error: the lease would already be expired, and the reaper would take it.
//
// A row whose task cannot be decoded (unregistered type or codec failure) does
// not fail the call: returning an error would stop taskqueue.Queue.Stream and
// the row would be claimed first again after every visibility window. It is
// returned as a lease whose task is the raw envelope, whose Do fails with
// ErrUnknownType, so the queue's normal Nack path retries or dead-letters it.
func (b *Backend) Claim(ctx context.Context, visibility time.Duration) (taskqueue.Lease, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if visibility <= 0 {
		return nil, fmt.Errorf("pgtaskqueue: claim: visibility must be positive, got %s", visibility)
	}

	token := uuid.NewString()
	sql, args, err := b.claimSQL(token, visibility)
	if err != nil {
		return nil, err
	}

	var (
		id, seq  uint64
		priority taskqueue.Priority
		typeName string
		payload  []byte
		attempt  int
		deadline time.Time
	)
	err = b.pool.QueryRow(ctx, sql, args...).
		Scan(&id, &seq, &priority, &typeName, &payload, &attempt, &deadline)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, taskqueue.ErrQueueEmpty
	}
	if err != nil {
		return nil, fmt.Errorf("pgtaskqueue: claim: %w", err)
	}

	task := decodeOrEnvelope(b.registry, id, seq, priority, typeName, payload)
	return &lease{token: token, task: task, attempt: attempt, deadline: deadline}, nil
}

// claimSQL builds the claim statement leasing the next ready row to token.
func (b *Backend) claimSQL(token string, visibility time.Duration) (sql string, args []any, err error) {
	// A scalar subquery runs exactly once. An IN (...) semi-join may rescan
	// it, and SKIP LOCKED would then lock and lease a second row. goqu's Eq
	// turns a dataset into IN, so the = comparison is built explicitly.
	next := postgres.SQL().From(b.table).
		Select(colID).
		Where(b.inQueue(), goqu.C(colLeaseToken).IsNull()).
		Order(b.order...).
		Limit(1).
		ForUpdate(exp.SkipLocked)
	return build("claim", postgres.SQL().Update(b.table).
		Set(goqu.Record{
			colLeaseToken:    token,
			colLeaseDeadline: goqu.L("now() + make_interval(secs => ?::float8)", visibility.Seconds()),
			colAttempt:       goqu.L(colAttempt + " + 1"),
		}).
		Where(b.inQueue(), exp.NewBooleanExpression(exp.EqOp, goqu.C(colID), next)).
		Returning(colID, colSeq, colPriority, colType, colPayload, colAttempt, colLeaseDeadline).
		Prepared(true))
}

// Ack permanently removes the leased task, but only while the lease is live by
// the database clock. An expired lease returns taskqueue.ErrLeaseNotFound and
// is left to the reaper, so a task is never both acked and dead-lettered.
//
// The deadline is compared with clock_timestamp(), not now(): now() is fixed
// when the statement starts, so an Ack that started just before the deadline
// and then waited on a lock would still pass. clock_timestamp() is evaluated
// when the row is checked, including the re-check PostgreSQL makes after
// waiting on a row that DeadLetter.Add has locked and rewritten. A row that
// DeadLetter.MoveLease deleted is simply gone once the wait ends.
//
// Nack deliberately has no such check, because the reaper settles expired
// leases through it.
func (b *Backend) Ack(ctx context.Context, token string) error {
	return b.release(ctx, "ack", postgres.SQL().Delete(b.table).
		Where(b.leased(token), goqu.C(colLeaseDeadline).Gt(goqu.L("clock_timestamp()"))).
		Prepared(true))
}

// Nack releases the lease. With requeue the task becomes claimable again and
// keeps its attempt count; otherwise it is deleted.
//
// Nack ignores cancellation of ctx and runs for at most releaseTimeout
// instead. taskqueue.Queue.Stream releases a claim it could not hand out
// with the context that was just canceled; honoring it would leave the task
// leased until its visibility window ran out.
func (b *Backend) Nack(ctx context.Context, token string, requeue bool) error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), releaseTimeout)
	defer cancel()
	if !requeue {
		return b.release(ctx, "nack", postgres.SQL().Delete(b.table).Where(b.leased(token)).Prepared(true))
	}
	return b.release(ctx, "nack", postgres.SQL().Update(b.table).
		Set(goqu.Record{colLeaseToken: nil, colLeaseDeadline: nil}).
		Where(b.leased(token)).
		Prepared(true))
}

// leased matches the row in this queue holding the lease token.
func (b *Backend) leased(token string) exp.Expression {
	return goqu.And(b.inQueue(), goqu.C(colLeaseToken).Eq(token))
}

func (b *Backend) release(ctx context.Context, op string, q sqlBuilder) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	sql, args, err := build(op, q)
	if err != nil {
		return err
	}
	tag, err := b.pool.Exec(ctx, sql, args...)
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
// At most reapBatchSize (500) leases are returned per call, in deadline order.
// Each call continues after the last lease the previous full page returned, and
// a page shorter than the limit sends the next call back to the oldest. Leases
// whose settle keeps failing keep their deadline, so without paging 500 of them
// would fill every sweep and the leases behind them would never be retried.
// The position is kept per Backend in memory; a new Backend starts from the
// oldest.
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

	b.reapMu.Lock()
	defer b.reapMu.Unlock()

	sql, args, err := b.reapSQL()
	if err != nil {
		return nil, err
	}

	rows, err := b.pool.Query(ctx, sql, args...)
	if err != nil {
		return nil, fmt.Errorf("pgtaskqueue: reap: %w", err)
	}
	defer rows.Close()

	var (
		expired []taskqueue.Lease
		lastPos reapPosition
	)
	for rows.Next() {
		var (
			id, seq         uint64
			priority        taskqueue.Priority
			typeName, token string
			payload         []byte
			attempt         int
			deadline        time.Time
		)
		if err := rows.Scan(&id, &seq, &priority, &typeName, &payload, &attempt, &token, &deadline); err != nil {
			return nil, fmt.Errorf("pgtaskqueue: reap: %w", err)
		}
		// Never abort the pass on an undecodable row: upstream discards the
		// whole sweep on error, which would strand every other expired lease.
		task := decodeOrEnvelope(b.registry, id, seq, priority, typeName, payload)
		expired = append(expired, &lease{token: token, task: task, attempt: attempt, deadline: deadline})
		lastPos = reapPosition{deadline: deadline, id: id}
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("pgtaskqueue: reap: %w", err)
	}

	b.reapAfter = nil
	if len(expired) == reapBatchSize {
		b.reapAfter = &lastPos
	}
	return expired, nil
}

// reapSQL builds the sweep query for the page after b.reapAfter. The row
// comparison matches the ORDER BY, so pages neither overlap nor skip leases.
func (b *Backend) reapSQL() (sql string, args []any, err error) {
	where := []exp.Expression{
		b.inQueue(), goqu.C(colLeaseToken).IsNotNull(), goqu.C(colLeaseDeadline).Lte(goqu.L("now()")),
	}
	if b.reapAfter != nil {
		where = append(where, goqu.L("(?, ?) > (?, ?)",
			goqu.C(colLeaseDeadline), goqu.C(colID), b.reapAfter.deadline, b.reapAfter.id))
	}
	return build("reap", postgres.SQL().From(b.table).
		Select(colID, colSeq, colPriority, colType, colPayload, colAttempt, colLeaseToken, colLeaseDeadline).
		Where(where...).
		Order(goqu.C(colLeaseDeadline).Asc(), goqu.C(colID).Asc()).
		Limit(reapBatchSize).
		Prepared(true))
}

// Len reports the number of ready (unleased) tasks in the queue.
func (b *Backend) Len(ctx context.Context) (int, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}

	sql, args, err := build("len", postgres.SQL().From(b.table).
		Select(goqu.COUNT(goqu.Star())).
		Where(b.inQueue(), goqu.C(colLeaseToken).IsNull()).
		Prepared(true))
	if err != nil {
		return 0, err
	}

	var count int
	if err := b.pool.QueryRow(ctx, sql, args...).Scan(&count); err != nil {
		return 0, fmt.Errorf("pgtaskqueue: len: %w", err)
	}
	return count, nil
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
