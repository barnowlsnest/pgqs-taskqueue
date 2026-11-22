package database

import (
	"context"
	"errors"
	"fmt"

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
// first used. Creating a partition briefly locks the parent table for all
// queues.
func AddQueuePartition(ctx context.Context, dbURL, targetSchema, queue string) error {
	if targetSchema == "" {
		return errors.New("target schema is required")
	}

	conn, err := pgx.Connect(ctx, dbURL)
	if err != nil {
		return fmt.Errorf("connecting to add queue partition: %w", err)
	}
	defer func() { _ = conn.Close(context.WithoutCancel(ctx)) }()

	fn := pgx.Identifier{targetSchema, "add_queue_partition"}.Sanitize()
	if _, err := conn.Exec(ctx, "SELECT "+fn+"($1)", queue); err != nil {
		return fmt.Errorf("adding partition for queue %q: %w", queue, err)
	}

	return nil
}
