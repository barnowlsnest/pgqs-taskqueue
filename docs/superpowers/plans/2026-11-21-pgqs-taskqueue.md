# pgqs-taskqueue Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Ship `github.com/barnowlsnest/pgqs-taskqueue` — a thin Postgres adapter implementing `taskqueue.Backend` and `taskqueue.DeadLetter` with opaque `type`+`[]byte` payloads, a codec registry, and required target-schema support.

**Architecture:** Embedded migrations roll into a caller-supplied schema via `pgqs-harness/mgr`. `pkg/pgtaskqueue` binds schema-qualified tables through `*postgres.DBPool`, claims with `FOR UPDATE SKIP LOCKED`, and rebuilds `DurableTask` values through a `Registry`. Apps wire `taskqueue.New(..., WithBackend, WithDeadLetter)` themselves.

**Tech Stack:** Go 1.27, `go-asynctasklib/v2`, `pgqs-harness/v2`, pgx v5, golang-migrate, testify suites, testcontainers postgres:16-alpine, Taskfile, GitHub Actions.

**Spec:** `docs/superpowers/specs/2026-11-21-pgqs-taskqueue-design.md`

## Global Constraints

- Module path: `github.com/barnowlsnest/pgqs-taskqueue` (no `/vN` until a breaking v2).
- Go `1.27`; mirror dependency majors from `pgqs-leaderelection` (`pgqs-harness/v2`, testify, testcontainers) and take `go-asynctasklib/v2` as a direct require.
- Target schema is **required** on `NewBackend`/`NewDeadLetter` and `AddQueuePartition`; empty schema → error. `RollOut`/`RollDown` take it from the URL's `search_path` instead, and the caller creates the schema.
- Tables are always schema-qualified in SQL; do not depend on ambient `search_path` for runtime queries.
- `DurableTask` = `taskqueue.Task` + `Type() string` + `Payload() []byte`; enqueue/DLQ reject non-durable tasks with `ErrNotDurable`.
- Map empty claim → `taskqueue.ErrQueueEmpty`; missing lease token → `taskqueue.ErrLeaseNotFound`; nil task → `taskqueue.ErrTaskNil`.
- Lease expiry predicates use Postgres `now()`; claim visibility deadline = `now() + visibility`.
- No LISTEN/NOTIFY, no tenant service, no wrapping of `taskqueue.Queue`.
- Repo chrome: copy patterns from `../pgqs-leaderelection` (Taskfile, `.golangci.yaml` with local prefix updated, `.github/workflows/{build,lint}.yml`, MIT LICENSE, `.gitignore`).

## Review Focus

- Duplicate `(queue_name, id)` enqueue — expect a clear unique-violation error, not a silent overwrite of a leased row.
- `Claim` when registry lacks the row’s `type` — expect a lease on the raw envelope whose `Do` fails with `ErrUnknownType`; the row stays leased until Ack/Nack or visibility expiry.
- `DeadLetter.Add` then `taskqueue.Queue.Redrive` — reconstructed task must still satisfy `DurableTask` so re-enqueue works.
- Two backends on different schemas sharing one pool — claims must not cross schemas.
- `Nack(requeue=false)` after DLQ path — task row removed; DLQ row retained.

## File structure

```
pgqs-taskqueue/
  go.mod / go.sum
  Taskfile.yml
  LICENSE / README.md / CLAUDE.md / .gitignore / .golangci.yaml
  .github/workflows/build.yml
  .github/workflows/lint.yml
  pkg/database/
    database.go                 # RollOut / RollDown(ctx, dbURL)
    database_test.go
    partition.go                # AddQueuePartition -> add_queue_partition()
    partition_test.go
    migrations/
      000001_taskqueue_tables.up.sql
      000001_taskqueue_tables.down.sql
  pkg/pgtaskqueue/
    durable.go                  # DurableTask, Codec
    envelope.go                 # raw envelope for undecodable rows
    registry.go                 # Codec, Registry
    errors.go
    options.go                  # shared options: queue name, mode, registry
    backend.go                  # Backend
    backend_test.go
    deadletter.go               # DeadLetter
    deadletter_test.go
    suite_test.go               # shared testcontainer + schema helper
    queue_integration_test.go   # taskqueue.New end-to-end
```

---

### Task 1: Repo scaffold + schema migrations + RollOut/RollDown

**Files:**
- Create: all repo chrome listed above; `pkg/database/database.go`; `pkg/database/migrations/000001_taskqueue_tables.{up,down}.sql`; `pkg/database/database_test.go`
- Test: `pkg/database/database_test.go`

**Interfaces:**
- Consumes: `pgqs-harness/v2/db` (`db.RollOut`/`db.RollDown` over the embedded FS)
- Produces:
  - `func RollOut(ctx context.Context, dbURL string) error`
  - `func RollDown(ctx context.Context, dbURL string) error`
  - Tables in the URL's `search_path` schema: `task_queues`, `dead_letters` (columns per spec)

**Migration shape (up):**
- `task_queues`: `queue_name text not null`, `id bigint not null`, `seq bigint not null`, `priority bigint not null`, `type text not null`, `payload bytea not null`, `attempt int not null default 0`, `lease_token text null`, `lease_deadline timestamptz null`, `created_at timestamptz not null default now()`, `primary key (queue_name, id)`
- Ready partial index for claim: `(queue_name, priority desc, seq asc)` where `lease_token is null` (and a FIFO-friendly `(queue_name, seq asc) where lease_token is null`)
- Lease lookup index on `lease_token` where not null
- Reap index on `(queue_name, lease_deadline)` where `lease_token is not null`
- `dead_letters`: `queue_name`, `id`, `seq`, `priority`, `type`, `payload`, `reason text not null`, `attempts int not null default 0`, `dead_at timestamptz not null default now()`, `primary key (queue_name, id)`
- Both tables `PARTITION BY LIST (queue_name)` with `DEFAULT` partitions `task_queues_default` / `dead_letters_default`; migration-defined SQL function `add_queue_partition(queue)` (called by `database.AddQueuePartition`) adds `<table>_q_<queue>` pairs (errors on >63-byte names, existing partitions, or rows already in the default partition).

**RollOut behavior:** no schema argument; the target schema is the URL's `search_path` (quoted for mixed-case names) and must already exist (the caller creates it). Runs harness `db.RollOut` over the embedded migrations; `migrate.ErrNoChange` is success. `RollDown` runs `db.RollDown` the same way.

- [ ] **Step 1: Scaffold module + chrome**

Init git if needed. `go mod init github.com/barnowlsnest/pgqs-taskqueue`, set `go 1.27`, add requires, copy Taskfile/CI/golangci/LICENSE/gitignore from `pgqs-leaderelection` with module path/local-prefix updates. Minimal README + CLAUDE.md describing `task` commands and schema-required API.

- [ ] **Step 2: Write failing test `TestDatabaseSuite/TestRollOutCreatesTablesInTargetSchema`**

Assertions: create container; create schema `tq_tenant_a`; `RollOut(ctx, <connStr with search_path=tq_tenant_a>)`; query `information_schema.tables` for schema `tq_tenant_a` and names `task_queues`, `dead_letters` → true; same names in `public` → false.

- [ ] **Step 3: Run test — expect fail**

Run: `go test ./pkg/database/ -run TestDatabaseSuite -v`  
Expected: FAIL (package/symbols missing or tables absent)

- [ ] **Step 4: Implement migrations + `RollOut`/`RollDown`**

- [ ] **Step 5: Run test — expect pass**

Run: `go test ./pkg/database/ -race -timeout 5m -v`  
Expected: PASS

- [ ] **Step 6: Commit**

```bash
git add -A
git commit -m "$(cat <<'EOF'
feat: scaffold pgqs-taskqueue with schema-targeted migrations

EOF
)"
```

---

### Task 2: DurableTask, errors, Registry

**Files:**
- Create: `pkg/pgtaskqueue/durable.go`, `errors.go`, `registry.go`, `registry_test.go`
- Test: `pkg/pgtaskqueue/registry_test.go`

**Interfaces:**
- Consumes: `taskqueue.Task`, `taskqueue.Priority`
- Produces:
  - `type DurableTask interface { taskqueue.Task; Type() string; Payload() []byte }`
  - `var ErrNotDurable error`
  - `var ErrUnknownType error`
  - `var ErrEmptySchema error` (if not reusing harness’s)
  - `type Codec interface { Type() string; Unmarshal(id, seq uint64, priority taskqueue.Priority, payload []byte) (DurableTask, error) }`
  - `type Registry struct` with `func NewRegistry() *Registry`, `func (r *Registry) Register(c Codec) error`, `func (r *Registry) Unmarshal(typeName string, id, seq uint64, priority taskqueue.Priority, payload []byte) (DurableTask, error)`
  - Optional test helper: `type BytesTask struct{...}` implementing `DurableTask` for later tasks (can live in `suite_test.go` instead)

`Register` rejects empty type or duplicate type. `Unmarshal` unknown type → `ErrUnknownType`. Returned value must implement `DurableTask`.

- [ ] **Step 1: Write failing tests**

`TestRegistrySuite/TestRegisterAndUnmarshalRoundTrip` — register codec for `"echo"`; unmarshal payload `[]byte("hi")` with id/seq/priority; assert Type/Payload/ID/Seq/Priority.  
`TestRegistrySuite/TestUnknownType` — `errors.Is(err, ErrUnknownType)`.  
`TestRegistrySuite/TestDuplicateRegister` — second register same type errors.

- [ ] **Step 2: Run — expect fail**

Run: `go test ./pkg/pgtaskqueue/ -run TestRegistrySuite -v`

- [ ] **Step 3: Implement durable/errors/registry**

- [ ] **Step 4: Run — expect pass**

Run: `go test ./pkg/pgtaskqueue/ -run TestRegistrySuite -race -v`

- [ ] **Step 5: Commit**

```bash
git commit -am "$(cat <<'EOF'
feat: add DurableTask contract and codec registry

EOF
)"
```

---

### Task 3: Postgres Backend

**Files:**
- Create: `pkg/pgtaskqueue/options.go`, `backend.go`, `backend_test.go`, `suite_test.go` (shared container: migrate schema, pool, registry with test codec)
- Modify: none outside `pkg/pgtaskqueue`
- Test: `pkg/pgtaskqueue/backend_test.go`

**Interfaces:**
- Consumes: Task 1 `database.RollOut`; Task 2 `Registry`/`DurableTask`; `*postgres.DBPool`
- Produces:
  - `func NewBackend(pool *postgres.DBPool, schema string, opts ...Option) (*Backend, error)`
  - `Backend` methods matching `taskqueue.Backend`
  - Options: `WithQueueName(string)` default `"default"`; `WithMode(taskqueue.Mode)` default `ModePriority`; `WithRegistry(*Registry)` required (nil → error)

**Claim algorithm (pin this):** single transaction; `UPDATE … SET lease_token=$token, lease_deadline=now()+$visibility, attempt=attempt+1 WHERE (queue_name, id) IN (SELECT queue_name, id FROM … WHERE queue_name=$q AND lease_token IS NULL ORDER BY <mode> FOR UPDATE SKIP LOCKED LIMIT 1) RETURNING …`; hydrate via registry; on registry error, return a lease on the raw envelope (its `Do` fails with `ErrUnknownType`) so the Nack path retries or dead-letters it. Empty selection → `taskqueue.ErrQueueEmpty`.

**Ack:** `DELETE … WHERE lease_token=$token`; 0 rows → `ErrLeaseNotFound`.  
**Nack requeue:** clear token/deadline where token matches; keep attempt.  
**Nack drop:** delete by token.  
**ReapExpired:** `SELECT … WHERE queue_name=$q AND lease_token IS NOT NULL AND lease_deadline <= now()` `ORDER BY lease_deadline, id LIMIT 500` — no mutation; hydrate each, returning an undecodable row as a raw envelope instead of failing the sweep.  
**Len:** count rows with `lease_token IS NULL` for queue.  
**Enqueue:** insert from `DurableTask`; unique violation → wrapped error.

- [ ] **Step 1: Write failing suite tests**

Cover at least:
- `TestEnqueueClaimAck`
- `TestClaimOrderingPriorityAndFIFO` (same expected ID order as asynctasklib memory tests)
- `TestNackRequeuePreservesAttempt`
- `TestReapExpiredDoesNotMutateThenNackRequeues`
- `TestClaimEmpty`
- `TestDuplicateID`
- `TestClaimUnknownTypeReturnsEnvelope`
- `TestEmptySchemaRejected`
- `TestSchemaIsolation` (two schemas, enqueue in A, claim on B → empty; claim on A → task)

- [ ] **Step 2: Run — expect fail**

Run: `go test ./pkg/pgtaskqueue/ -run TestBackendSuite -v`

- [ ] **Step 3: Implement `NewBackend` + methods**

Build every query with goqu through pgqs-harness `postgres.SQL()` (`Prepared(true)`), schema-qualifying tables with `goqu.S(schema).Table(...)`. Generate lease tokens with `github.com/google/uuid`.

- [ ] **Step 4: Run — expect pass**

Run: `go test ./pkg/pgtaskqueue/ -run TestBackendSuite -race -timeout 5m -v`

- [ ] **Step 5: Commit**

```bash
git commit -am "$(cat <<'EOF'
feat: implement Postgres taskqueue Backend

EOF
)"
```

---

### Task 4: Postgres DeadLetter

**Files:**
- Create: `pkg/pgtaskqueue/deadletter.go`, `deadletter_test.go`
- Test: `pkg/pgtaskqueue/deadletter_test.go`

**Interfaces:**
- Consumes: Task 2 registry/DurableTask; same options/`schema`/`queue_name` as Backend
- Produces:
  - `func NewDeadLetter(pool *postgres.DBPool, schema string, opts ...Option) (*DeadLetter, error)`
  - Methods matching `taskqueue.DeadLetter`
  - `Add` upserts by `(queue_name, id)` (overwrite like memory map); requires `DurableTask`; stores `reason.Error()` text
  - `List` returns up to `limit` (limit≤0 → all), hydrating via registry; an undecodable row is returned as a raw envelope so List and Redrive keep working
  - `Remove` by id within queue_name; missing id is success (memory deletes no-op)
  - `Len` counts rows for queue_name

- [ ] **Step 1: Write failing tests**

`TestDeadLetterSuite/TestAddListRemoveLen`, `TestAddOverwritesSameID`, `TestAddRejectsNonDurable`, `TestListUnknownTypeReturnsEnvelope` (keep row; List returns it as a raw envelope with the stored type and payload).

- [ ] **Step 2: Run — expect fail**

Run: `go test ./pkg/pgtaskqueue/ -run TestDeadLetterSuite -v`

- [ ] **Step 3: Implement `DeadLetter`**

- [ ] **Step 4: Run — expect pass**

Run: `go test ./pkg/pgtaskqueue/ -run TestDeadLetterSuite -race -timeout 5m -v`

- [ ] **Step 5: Commit**

```bash
git commit -am "$(cat <<'EOF'
feat: implement Postgres taskqueue DeadLetter

EOF
)"
```

---

### Task 5: Queue integration + README

**Files:**
- Create: `pkg/pgtaskqueue/queue_integration_test.go`
- Modify: `README.md` (install, schema creation + RollOut via search_path, registry, NewBackend/NewDeadLetter, `taskqueue.New` example)
- Test: `pkg/pgtaskqueue/queue_integration_test.go`

**Interfaces:**
- Consumes: Task 3 + 4 + `taskqueue.New` / `WithBackend` / `WithDeadLetter` / `WithMaxAttempts(2)`

- [ ] **Step 1: Write failing integration tests**

- `TestQueueIntegrationSuite/TestAckPath` — enqueue durable task; `Dequeue`; `Ack`; `Len==0`; DLQ len 0  
- `TestQueueIntegrationSuite/TestMaxAttemptsGoesToPostgresDLQ` — always Nack; after max attempts, backend empty and DLQ has the task with same Type/Payload  
- `TestQueueIntegrationSuite/TestRedrive` — force into DLQ; `Redrive(id)`; claim succeeds  
- `TestQueueIntegrationSuite/TestSurviveNewBackendInstance` — enqueue; discard backend; `NewBackend` on same pool/schema; claim still works  
- `TestQueueIntegrationSuite/TestConcurrentClaimers` — N tasks, 2 claimers, each id claimed once (SKIP LOCKED smoke)

- [ ] **Step 2: Run — expect fail**

Run: `go test ./pkg/pgtaskqueue/ -run TestQueueIntegrationSuite -v`

- [ ] **Step 3: Fix any gaps; write README example**

Example must show creating the schema and `database.RollOut(ctx, migrateURL)`, registry register, `NewBackend`/`NewDeadLetter` with schema, and `taskqueue.New`.

- [ ] **Step 4: Full verify**

Run: `task test` and `task lint`  
Expected: PASS

- [ ] **Step 5: Commit**

```bash
git commit -am "$(cat <<'EOF'
feat: verify taskqueue wiring and document Postgres adapter

EOF
)"
```

---

## Self-review notes

- Spec coverage: Backend, DeadLetter, registry/bytes envelope, schema param, sister chrome, SKIP LOCKED, reap-without-mutate, crash survival — each mapped to a task.
- Tenant rollout service intentionally absent (non-goal).
- Review Focus items each have a named test in Tasks 3–5.
