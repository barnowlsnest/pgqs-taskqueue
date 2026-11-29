# pgqs-taskqueue

PostgreSQL-backed durable task storage for
[`go-asynctasklib`](https://github.com/barnowlsnest/go-asynctasklib).

Requires Go 1.27+ and PostgreSQL 16+ (tested on 16, 17, 18 and 19).

> **Status: pre-1.0.** The Go API may still change in a minor release; every
> breaking change is listed in [CHANGELOG.md](CHANGELOG.md). The database schema
> is stable: released migrations are never edited, and schema changes ship as
> new migrations that `RollOut` applies.

## How it works

![How pgqs-taskqueue works](assets/architecture.svg)

## Database migrations

`RollOut` applies the embedded migrations and `RollDown` rolls them back. Both
take the target schema from the database URL's `search_path` (quote mixed-case
names, e.g. `search_path="TenantA"`); without one they migrate into the server
default. They do not create the schema, so create it first. `RollOut` on an
up-to-date database, or `RollDown` with nothing to roll back, is not an error.

> **`RollDown` deletes data.** It drops `task_queues`, `dead_letters` and every
> per-queue partition, with all pending and dead-lettered tasks in them. It is
> meant for tests and teardown, not for routine deploys.

```go
// migrateURL is dbURL with search_path=tenant_tasks.
if err := database.RollOut(ctx, migrateURL); err != nil {
	return err
}
```

![Migrations and per-queue partitions](assets/migrations.svg)

### Per-queue partitions

`task_queues` and `dead_letters` are list-partitioned by queue name. Every
queue lands in the catch-all `task_queues_default` / `dead_letters_default`
partitions unless it has its own. Give a busy queue its own partitions, so its
vacuum, bloat and index size stay separate from other queues:

```go
if err := database.AddQueuePartition(ctx, dbURL, "tenant_tasks", "email"); err != nil {
	return err
}
```

This calls the `tenant_tasks.add_queue_partition('email')` SQL function that
`RollOut` installs (it can also be called directly from SQL). It creates
`task_queues_q_email` and `dead_letters_q_email` in one statement. Call it
before the queue is first used: it fails if the default partitions already hold
rows for that queue. It also fails if the partitions already exist, or if the
queue name makes a partition name longer than 63 bytes.

Creating a partition takes an `ACCESS EXCLUSIVE` lock on the parent table and
its default partition and scans the default partition while holding it, so
every queue in the schema waits for as long as that scan takes. Run it while
the default partition is small, or set a `lock_timeout`. `RollDown` drops all
partitions with the tables.

## Usage

```bash
go get github.com/barnowlsnest/pgqs-taskqueue
```

Tasks must implement `pgtaskqueue.DurableTask` (a `taskqueue.Task` plus
`Type()` and `Payload()`), and each task type needs a `Codec` registered so
claimed and dead-lettered tasks can be rebuilt from their stored bytes.
Register every codec before workers start; the registry is not safe for
concurrent use. Ids, seqs and priorities are stored as `bigint`, so values above
`math.MaxInt64` are rejected on enqueue. A codec that returns a nil task is
treated like one that fails: the row comes back as a raw envelope (see below).
Build backends and dead-letter stores with `NewBackend` and `NewDeadLetter`;
their zero values are not usable.

![Registry, options and constructors](assets/setup.svg)

```go
const schema = "tenant_tasks"

pool, err := pgxpool.New(ctx, dbURL)
if err != nil {
	return err
}
defer pool.Close()

// 1. Create the schema, then migrate into it (both idempotent). migrateURL is
//    dbURL with search_path=tenant_tasks.
if _, err := pool.Exec(ctx, "CREATE SCHEMA IF NOT EXISTS "+pgx.Identifier{schema}.Sanitize()); err != nil {
	return err
}
if err := database.RollOut(ctx, migrateURL); err != nil {
	return err
}

// 2. Register a codec for every durable task type.
registry := pgtaskqueue.NewRegistry()
if err := registry.Register(emailCodec{}); err != nil {
	return err
}

// 3. Build the Postgres backend and dead-letter store for the schema.
opts := []pgtaskqueue.Option{
	pgtaskqueue.WithQueueName("emails"),
	pgtaskqueue.WithRegistry(registry),
}
backend, err := pgtaskqueue.NewBackend(pool, schema, opts...)
if err != nil {
	return err
}
deadLetter, err := pgtaskqueue.NewDeadLetter(pool, schema, opts...)
if err != nil {
	return err
}

// 4. Wire them into the queue from go-asynctasklib.
queue, err := taskqueue.New(ctx,
	taskqueue.WithBackend(backend),
	taskqueue.WithDeadLetter(deadLetter),
	taskqueue.WithMaxAttempts(3),
)
if err != nil {
	return err
}
defer queue.Close(ctx)

if err := queue.Enqueue(ctx, &emailTask{ /* ... */ }); err != nil {
	return err
}

claim, err := queue.Dequeue(ctx, 5*time.Second)
if err != nil {
	return err
}
if err := claim.Task().Do(ctx); err != nil {
	return claim.Nack(ctx, err) // requeues, or dead-letters after 3 attempts
}
return claim.Ack(ctx)
```

![Task lifecycle in task_queues](assets/lifecycle.svg)

Any number of backends, in any number of processes, may share a queue; claims
use `FOR UPDATE SKIP LOCKED` and time-based leases, so no connection is held
while a task runs. `queue.Redrive(ctx, id)` moves a dead-lettered task back
onto the queue. `DeadLetter` implements `taskqueue.EntryRemover`, so Redrive
removes only the entry it re-enqueued: if the task dies again before that
removal, its new entry is kept.

![Concurrent claims and ordering](assets/claiming.svg)

A claimed task whose type has no registered codec is not an error: its `Do`
fails with `pgtaskqueue.ErrUnknownType`, so `Nack` retries or dead-letters it
like any other failure, with the original type and payload kept. Expired leases
are reaped in batches of up to 500 per sweep, and each sweep continues where the
previous one stopped, so leases that keep failing to settle cannot hold back the
ones that expired after them.

![Tasks with no registered codec](assets/unknown-type.svg)

### Dead-lettering is atomic when the backend and store are paired

A `DeadLetter` and a `Backend` built on the same pool, schema and queue name
(as in the example above, which shares `opts`) are paired: `DeadLetter`
implements go-asynctasklib's `taskqueue.LeaseMover`, so the queue dead-letters
an exhausted lease with one statement that deletes the task row by its lease
token and writes it to `dead_letters`. Only the holder of the current token can
move a task: when two reapers settle the same lease the first moves it and the
second finds nothing, and a stale reaper whose task has since been redriven
finds nothing too. Both get `ErrLeaseNotFound`.

![Dead-lettering: paired move vs Add fallback](assets/dead-letter.svg)

Pairing is checked once in `taskqueue.New`, on the exact `*pgtaskqueue.Backend`
value passed to `WithBackend`. Wrapping the backend (for example in an
instrumentation decorator), or building the two on separate pools to the same
database, turns pairing off without any error. The queue then falls back to
`DeadLetter.Add` followed by `Backend.Nack`. `Add` writes only while the task
row exists and holds a lease, so a late second reaper writes nothing and gets
`ErrLeaseNotFound`, and so does a stale reaper whose task was redriven and is
waiting to be claimed. `Add` matches the row by id rather than by token,
though: a stale reaper whose task was redriven and already claimed again can
still dead-letter it.

`DeadLetter` only works with a `Backend` that stores tasks in the same
`task_queues` table, meaning the same database, schema and queue name. With any
other backend, such as `taskqueue.NewMemoryBackend` or a `Backend` on a different
schema or queue name, `Add` finds no task row and returns `ErrLeaseNotFound`.
Exhausted tasks are then never dead-lettered: they stay in the backend and the
reaper retries them on every sweep. Use `taskqueue.NewMemoryDeadLetter` (or
another store) with those backends.

Failure reasons are stored as text. PostgreSQL text cannot hold NUL bytes or
invalid UTF-8, so NUL bytes are dropped from the message and invalid byte
sequences become U+FFFD; listed reasons are plain errors with that message.

![Inspecting and redriving dead letters](assets/redrive.svg)

### Delivery is at least once

![Lease expiry, the reaper and at-least-once delivery](assets/reaper.svg)

`Ack` succeeds only while the lease is live by the database clock, checked at
the moment the row is deleted, not when the statement started. A worker that
finishes after its visibility timeout gets `taskqueue.ErrLeaseNotFound` from
`claim.Ack`, and the reaper retries or dead-letters the task as if the worker
had crashed. Dead-lettering takes the task row's lock in the same statement
that writes the dead-letter entry (the paired move deletes the row; the `Add`
fallback rewrites it), so an `Ack` that was waiting on that row, for example
behind `AddQueuePartition`'s lock, finds it gone or re-checks the deadline
afterwards, and fails. A task is therefore never both acked and dead-lettered,
but a task that runs past its lease may run again. To keep that safe:

1. **Make tasks idempotent, keyed by task id.** In the same transaction as the
   task's own writes, record its id in a table of processed ids
   (`INSERT ... ON CONFLICT DO NOTHING`) and skip the work if the id was
   already there. A second run then changes nothing. This is the only real
   guarantee against duplicate effects.
2. **Size the lease above the longest run.** Set
   `taskqueue.WithVisibilityTimeout` well above the task's worst-case runtime,
   and give `Do` a context deadline shorter than that timeout, so a slow task
   fails and is retried instead of still running when its lease expires:

```go
const visibility = 2 * time.Minute

queue, err := taskqueue.New(ctx,
	taskqueue.WithBackend(backend),
	taskqueue.WithDeadLetter(deadLetter),
	taskqueue.WithVisibilityTimeout(visibility),
)
// ...
runCtx, cancel := context.WithTimeout(ctx, visibility-10*time.Second)
err = claim.Task().Do(runCtx)
cancel()
```

The second measure makes reruns rare, and the first makes them harmless.

## Development

```bash
task build
task test
task lint
task update
```

Tests require a running Docker daemon. See [CONTRIBUTING.md](CONTRIBUTING.md)
for the workflow and conventions.

## Security

Report vulnerabilities privately, as described in [SECURITY.md](SECURITY.md).

## License

MIT — see [LICENSE](LICENSE).
