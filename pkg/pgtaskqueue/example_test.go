package pgtaskqueue_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/url"
	"os"
	"time"

	"github.com/barnowlsnest/go-asynctasklib/v2/pkg/taskqueue"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/barnowlsnest/pgqs-taskqueue/pkg/database"
	"github.com/barnowlsnest/pgqs-taskqueue/pkg/pgtaskqueue"
)

// emailTask is a durable task: its payload is everything needed to rebuild it.
type emailTask struct {
	id, seq uint64
	To      string `json:"to"`
	Subject string `json:"subject"`
}

func (t *emailTask) Do(context.Context) error {
	fmt.Printf("sending %q to %s\n", t.Subject, t.To)
	return nil
}

func (t *emailTask) ID() uint64                   { return t.id }
func (t *emailTask) Seq() uint64                  { return t.seq }
func (t *emailTask) Priority() taskqueue.Priority { return taskqueue.PriorityNormal }
func (t *emailTask) Type() string                 { return "email" }

// Payload cannot report an error, so it must not fail: a struct of strings
// always marshals. A task whose encoding can fail should encode when it is
// built and keep the bytes.
func (t *emailTask) Payload() []byte {
	payload, _ := json.Marshal(t)
	return payload
}

// emailCodec rebuilds emailTask values from their stored payload.
type emailCodec struct{}

func (emailCodec) Type() string { return "email" }

func (emailCodec) Unmarshal(id, seq uint64, _ taskqueue.Priority, payload []byte) (pgtaskqueue.DurableTask, error) {
	task := &emailTask{id: id, seq: seq}
	if err := json.Unmarshal(payload, task); err != nil {
		return nil, err
	}
	return task, nil
}

// Example migrates a schema, wires the PostgreSQL backend and dead-letter store
// into a go-asynctasklib queue, and processes one task. It needs a database,
// so it is compiled but not run by go test.
func Example() {
	if err := runEmailQueue(context.Background(), os.Getenv("DATABASE_URL")); err != nil {
		fmt.Println(err)
	}
}

func runEmailQueue(ctx context.Context, dbURL string) error {
	const schema = "tenant_tasks"

	pool, err := pgxpool.New(ctx, dbURL)
	if err != nil {
		return err
	}
	defer pool.Close()

	// RollOut migrates into the URL's search_path and does not create the schema.
	if _, err := pool.Exec(ctx, "CREATE SCHEMA IF NOT EXISTS "+pgx.Identifier{schema}.Sanitize()); err != nil {
		return err
	}
	migrateURL, err := url.Parse(dbURL)
	if err != nil {
		return err
	}
	query := migrateURL.Query()
	query.Set("search_path", schema)
	migrateURL.RawQuery = query.Encode()
	if err := database.RollOut(ctx, migrateURL.String()); err != nil {
		return err
	}

	registry := pgtaskqueue.NewRegistry()
	if err := registry.Register(emailCodec{}); err != nil {
		return err
	}

	// Sharing the options pairs the two, so dead-lettering is one atomic move.
	opts := []pgtaskqueue.Option{pgtaskqueue.WithQueueName("emails"), pgtaskqueue.WithRegistry(registry)}
	backend, err := pgtaskqueue.NewBackend(pool, schema, opts...)
	if err != nil {
		return err
	}
	deadLetter, err := pgtaskqueue.NewDeadLetter(pool, schema, opts...)
	if err != nil {
		return err
	}

	queue, err := taskqueue.New(ctx,
		taskqueue.WithBackend(backend),
		taskqueue.WithDeadLetter(deadLetter),
		taskqueue.WithMaxAttempts(3),
	)
	if err != nil {
		return err
	}
	defer func() { _ = queue.Close(context.WithoutCancel(ctx)) }()

	if err := queue.Enqueue(ctx, &emailTask{id: 1, seq: 1, To: "user@example.com", Subject: "Welcome"}); err != nil {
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
}
