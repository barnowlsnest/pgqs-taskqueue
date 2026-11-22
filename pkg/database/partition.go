package database

import (
	"context"
	"errors"
	"fmt"

	"github.com/barnowlsnest/pgqs-harness/v2/postgres"
	"github.com/doug-martin/goqu/v9"
	"github.com/jackc/pgx/v5"
)

// AddQueuePartition gives queue its own partition of both task_queues and
// dead_letters in targetSchema, named <table>_q_<queue>, by calling the
// schema's add_queue_partition function. Queues without one keep using the
// catch-all default partitions.
//
// Both partitions are created by one statement, so on error neither exists.
// It returns an error when the queue name is empty or makes a partition name
// longer than 63 bytes, when the partitions already exist, or when the default
// partition already holds rows for queue; create partitions before a queue is
// first used.
//
// Creating a partition takes an ACCESS EXCLUSIVE lock on the parent table and
// on its default partition, then scans the default partition while holding
// them. Every queue in the schema is blocked for as long as that scan takes,
// which grows with the size of the default partition; there is no
// lock_timeout, so set one on the connection's URL if that matters.
func AddQueuePartition(ctx context.Context, dbURL, targetSchema, queue string) error {
	if targetSchema == "" {
		return errors.New("target schema is required")
	}

	conn, err := pgx.Connect(ctx, dbURL)
	if err != nil {
		return fmt.Errorf("connecting to add queue partition: %w", err)
	}
	defer func() { _ = conn.Close(context.WithoutCancel(ctx)) }()

	// goqu has no schema-qualified function call; the literal's first ? renders
	// the quoted identifier, the second the queue as a bind parameter.
	fn := goqu.S(targetSchema).Table("add_queue_partition")
	sql, args, err := postgres.SQL().Select(goqu.L("?(?)", fn, queue)).Prepared(true).ToSQL()
	if err != nil {
		return fmt.Errorf("adding partition for queue %q: build query: %w", queue, err)
	}

	if _, err := conn.Exec(ctx, sql, args...); err != nil {
		return fmt.Errorf("adding partition for queue %q: %w", queue, err)
	}

	return nil
}
