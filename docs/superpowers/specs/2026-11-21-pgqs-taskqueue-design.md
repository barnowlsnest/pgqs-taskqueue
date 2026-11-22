# pgqs-taskqueue design

**Date:** 2026-11-21  
**Status:** approved  
**Module:** `github.com/barnowlsnest/pgqs-taskqueue`

## Intent

Provide a thin PostgreSQL adapter that implements `go-asynctasklib/v2/pkg/taskqueue`’s `Backend` and `DeadLetter` interfaces so queued work survives process restarts and failures, and can be claimed safely across multiple workers.

Apps keep using `taskqueue.New` with `WithBackend` / `WithDeadLetter`; this library owns durable storage and lease mechanics only.

## Why

The in-memory backend loses all work on crash. Operators already run Postgres in the pgqs ecosystem and want at-least-once delivery with the same claim/ack/nack/reaper contract, without adopting a separate broker.

## Goals

- Implement `taskqueue.Backend` with durable ready/leased rows and `SELECT … FOR UPDATE SKIP LOCKED` claims.
- Implement `taskqueue.DeadLetter` in the same library so a Postgres-backed queue does not silently fall back to an in-memory DLQ.
- Persist task bodies as opaque `type` + `[]byte` and rebuild runnable `taskqueue.Task` values via a type registry.
- Match sister-library shape: Go 1.27+, `pgqs-harness` migrations/pool patterns, testcontainers, Taskfile, CI, MIT.
- Accept an explicit **target schema** on migrate and on Backend/DeadLetter construction so a future service can roll queues into `pgqs-tenants` tenant schemas without API breakage.

## Non-goals

- Wrapping or replacing `taskqueue.Queue` (no batteries-included constructor that hides the interfaces).
- `LISTEN/NOTIFY` wake (callers keep using Queue’s poll/reaper; wake can be added later).
- Reviving or wrapping the older `pgqs-queues` SQL-function API.
- Building the tenant queue rollout **service** itself (that future service will compose `pgqs-tenants` + this library).
- Admin UI, metrics package, or tenant lifecycle management.
- Delayed/scheduled enqueue or retry backoff (taskqueue itself treats requeue as immediate today).

## Anti-goals

- Losing ready or leased tasks across process restart.
- Interpreting payload bytes inside SQL or the backend (codecs own that).
- Holding a pooled connection for the whole lease lifetime (claim updates a row; lease is time-based, not session-pinned).

## Constraints

- Must satisfy `taskqueue.Backend` and `taskqueue.DeadLetter` exactly; map errors with `errors.Is` to `ErrQueueEmpty`, `ErrLeaseNotFound`, `ErrTaskNil` where applicable.
- `taskqueue.Task` includes `Do(ctx)` and cannot be stored as a Go value; durability requires an envelope.
- Ordering is a backend property: `ModePriority` (priority desc, seq asc) or `ModeFIFO` (seq asc), configured at construction; `WithMode` on Queue is ignored when a custom backend is set.
- `ReapExpired` must return expired leases **without** mutating them; `Queue.route` then `Nack`s (requeue or drop) after optional `DeadLetter.Add`.
- Reconstructed tasks used for DLQ and `Redrive` must still carry `Type` + `Payload` so they can be re-enqueued.
- Target PostgreSQL schema is a required construction parameter (not hard-coded to `public`); migrations take it from the database URL's `search_path`. Tables are schema-qualified at query time (same idea as `pgqs-harness` `BaseDAO`). Empty schema is an error for the constructors and `AddQueuePartition`.

## Approaches considered

| Approach | Trade-off | Decision |
| --- | --- | --- |
| **1. Thin adapter** (`Backend` + `DeadLetter` + registry + migrations) | Small surface; apps wire Queue themselves | **Chosen** |
| 2. Batteries-included helper (Queue wiring, NOTIFY, named-queue product API) | Faster adopt; more opinions / overlap with taskqueue | Rejected |
| 3. Revive `pgqs-queues` SQL functions as the backend | Reuses old SQL; poor fit to current lease/reaper semantics | Rejected |

Task round-trip (chosen earlier): **envelope + type registry**, payload is opaque bytes — not handler-only envelopes or external pointers.

## Design

### Packages

```
pgqs-taskqueue/
  pkg/database/          # embed migrations; RollOut / RollDown; AddQueuePartition
  pkg/pgtaskqueue/       # Backend, DeadLetter, registry, DurableTask
```

Follow `pgqs-leaderelection` / `pgqs-tenants` layout (library only, no `cmd/`).

### Target schema

Future shape (out of scope here): a service uses `pgqs-tenants` to create/select a tenant schema, then calls this library to migrate and bind a queue inside that schema.

Therefore:

- `database.RollOut(ctx, dbURL)` / `RollDown(ctx, dbURL)` apply the embedded migrations through the harness `db.RollOut` / `db.RollDown`. The target schema comes from the URL's `search_path` (quoted for mixed-case names); the caller creates the schema first. `migrate.ErrNoChange` is not an error.
- `NewBackend` / `NewDeadLetter` take `schema` (required) and qualify all table references (`schema.task_queues`, etc.). Do not rely on the pool’s ambient `search_path` alone.
- `queue_name` still scopes logical queues **within** a schema; tenant isolation is the schema, not `queue_name`.

### Durable task contract

```go
// DurableTask is what Enqueue / DeadLetter.Add accept under Postgres.
// Claim/unmarshal must return a Task that also satisfies this so Redrive works.
type DurableTask interface {
    taskqueue.Task
    Type() string
    Payload() []byte
}
```

`Backend.Enqueue` / `DeadLetter.Add` type-assert `DurableTask`; otherwise return a clear sentinel (e.g. `ErrNotDurable`).

### Type registry

```go
type Codec interface {
    Type() string
    // Unmarshal rebuilds a DurableTask from stored fields + payload.
    Unmarshal(id, seq uint64, priority taskqueue.Priority, payload []byte) (DurableTask, error)
}

type Registry struct { /* type name → Codec */ }
```

- Register codecs before workers claim.
- Unknown `type` on claim: the claim succeeds with a raw envelope (stored id, seq, priority, type, payload) whose `Do` fails with `ErrUnknownType`, so the normal Nack path retries or dead-letters it. Failing the claim would stop `Queue.Stream` and re-claim the row first after every visibility window.
- Payload remains opaque `BYTEA`; no JSON schema enforced by this library.

### Schema (builder may refine names/indexes)

Single logical queue name per `Backend` / `DeadLetter` instance (constructor arg). Shared tables, scoped by `queue_name`.

Both tables are `PARTITION BY LIST (queue_name)` with catch-all `task_queues_default` / `dead_letters_default` partitions. `database.AddQueuePartition(ctx, dbURL, schema, queue)` calls the migration-defined SQL function `<schema>.add_queue_partition(queue)` (search_path pinned to the schema), which creates `task_queues_q_<queue>` and `dead_letters_q_<queue>` in one transaction for queue isolation (separate vacuum, bloat, index size). It errors when the partition name would exceed 63 bytes, when the partitions already exist, or when the default partition already holds rows for the queue. Runtime queries are unchanged; every one filters on `queue_name`, so Postgres prunes to one partition.

**`task_queues`**

| Column | Role |
| --- | --- |
| `queue_name` | logical queue |
| `id` | task id (`uint64`) |
| `seq` | ordering |
| `priority` | ordering (ignored in FIFO mode at claim time) |
| `type` | codec key |
| `payload` | `BYTEA` |
| `attempt` | delivery count |
| `lease_token` | nullable UUID/text; set while leased |
| `lease_deadline` | nullable timestamptz |
| `created_at` | insert time |

Claim path: select next ready row (`lease_token IS NULL`) for `queue_name`, ordered by mode, `FOR UPDATE SKIP LOCKED`, set token/deadline, increment `attempt`, return lease.

Ack: delete (or mark done and delete) by `lease_token`.  
Nack requeue: clear token/deadline, keep `attempt` and payload.  
Nack drop: delete by token.  
`Len`: count ready rows.  
`ReapExpired`: select leased rows with `lease_deadline <= now` without clearing them, at most 500 per sweep (oldest deadline first); hydrate via registry, returning an undecodable row as a raw envelope so one bad row does not fail the sweep.

Primary key / uniqueness: builder choice — recommend `(queue_name, id)` unique for enqueue idempotency discussion; if duplicate id enqueue is an error, document it.

**`dead_letters`**

| Column | Role |
| --- | --- |
| `queue_name` | logical queue |
| `id` | task id |
| `seq`, `priority`, `type`, `payload` | same envelope |
| `reason` | text |
| `attempts` | copied from the task row's `attempt` at Add time |
| `dead_at` | timestamptz |

Implements `Add` / `List` / `Remove` / `Len`. `Add` overwrites by id (same as memory DLQ map semantics). `Add` inserts only while the task row still exists (one `INSERT … SELECT` from `task_queues`); otherwise it writes nothing and returns nil. Upstream `route` adds before dropping the row, so a second settler (another reaper, or a reaper racing a worker's Ack) cannot overwrite the entry or dead-letter a finished task.

### Construction sketch

```go
// migrateURL is dbURL with search_path set to tenantSchema; the schema already exists.
if err := database.RollOut(ctx, migrateURL); err != nil { /* ... */ }

backend, err := pgtaskqueue.NewBackend(pool, tenantSchema,
    pgtaskqueue.WithQueueName("default"),
    pgtaskqueue.WithMode(taskqueue.ModePriority),
    pgtaskqueue.WithRegistry(reg),
)
dlq, err := pgtaskqueue.NewDeadLetter(pool, tenantSchema,
    pgtaskqueue.WithQueueName("default"),
    pgtaskqueue.WithRegistry(reg),
)

q, err := taskqueue.New(ctx, taskqueue.WithBackend(backend), taskqueue.WithDeadLetter(dlq))
```

Pool comes from the app (typically `pgqs-harness`); this library does not own process lifecycle or tenant creation.

### Concurrency and clocks

- Safe for concurrent use across processes via row locks + SKIP LOCKED.
- Lease deadlines compared consistently: prefer DB `now()` for claim/reap SQL predicates so multi-node skew does not strand leases; document that choice.
- Do not pin connections across `Do()` execution.

### Testing

- testcontainers `postgres` like sister libs.
- Contract tests: enqueue → claim → ack; nack requeue preserves attempt; max-attempts path into PG DLQ; reap expired then route; crash-safety via reconnecting a new Backend to the same DB and claiming remaining rows; SKIP LOCKED multi-claimer smoke.
- Registry unknown-type behavior covered.
- Schema isolation: migrate + operate in a non-`public` schema; empty schema rejected.

### Repo chrome (left to builder, mirror sisters)

README, LICENSE (MIT), CLAUDE.md, Taskfile, `.golangci` config, GitHub Actions build/lint, `go.mod` with `go-asynctasklib/v2` + `pgqs-harness/v2` + pgx.

## Left to the builder

- Exact SQL, indexes, and fillfactor.
- Exported error names and option helpers.
- Whether Ack hard-deletes or soft-deletes then purges (hard-delete is fine).
- Codec registration API details (`Register` vs functional options).
- Whether `queue_name` defaults to `"default"`.
- Whether `schema` is a positional arg or `WithSchema` (positional preferred — required, harder to omit).
- CI/matrix and golangci budget numbers (copy from a sister repo).

## Open questions for the human

None expected after approval — remaining items are builder calls above.
