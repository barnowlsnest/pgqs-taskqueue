# pgqs-taskqueue

PostgreSQL-backed durable task storage for
[`go-asynctasklib`](https://github.com/barnowlsnest/go-asynctasklib).

Requires Go 1.27+ and PostgreSQL.

## Database migrations

`RollOut` applies the embedded migrations and `RollDown` rolls them back. Both
take the target schema from the database URL's `search_path` (quote mixed-case
names, e.g. `search_path="TenantA"`); without one they migrate into the server
default. They do not create the schema, so create it first. `RollOut` on an
up-to-date database, or `RollDown` with nothing to roll back, is not an error.

```go
// migrateURL is dbURL with search_path=tenant_tasks.
if err := database.RollOut(ctx, migrateURL); err != nil {
	return err
}
```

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
`math.MaxInt64` are rejected on enqueue.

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

Any number of backends, in any number of processes, may share a queue; claims
use `FOR UPDATE SKIP LOCKED` and time-based leases, so no connection is held
while a task runs. `queue.Redrive(ctx, id)` moves a dead-lettered task back
onto the queue.

A claimed task whose type has no registered codec is not an error: its `Do`
fails with `pgtaskqueue.ErrUnknownType`, so `Nack` retries or dead-letters it
like any other failure, with the original type and payload kept. Expired leases
are reaped in batches of up to 500 per sweep. A task is dead-lettered only
while its row still exists, so when two processes settle the same lease (two
reapers, or a reaper and a worker's late Ack) only the first one counts.

## Development

```bash
task build
task test
task lint
task update
```

Tests require a running Docker daemon.

## License

MIT — see [LICENSE](LICENSE).
