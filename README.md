# pgqs-taskqueue

PostgreSQL-backed durable task storage for
[`go-asynctasklib`](https://github.com/barnowlsnest/go-asynctasklib).

Requires Go 1.27+ and PostgreSQL.

## Database migrations

Migrations require an explicit target schema. `RollOut` creates the schema
when it does not exist and installs the taskqueue tables there.

```go
if err := database.RollOut(ctx, dbURL, "tenant_tasks"); err != nil {
	return err
}
```

Use `database.RollDown(ctx, dbURL, "tenant_tasks")` to roll the migrations
back. An empty schema is rejected by both functions.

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

// 1. Create the schema and tables (idempotent).
if err := database.RollOut(ctx, dbURL, schema); err != nil {
	return err
}

pool, err := pgxpool.New(ctx, dbURL)
if err != nil {
	return err
}
defer pool.Close()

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
are reaped in batches of up to 500 per sweep.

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
