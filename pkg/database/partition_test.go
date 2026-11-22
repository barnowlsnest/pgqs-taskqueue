package database

import (
	"fmt"
	"strings"
)

// partitionOf reports which partition holds the row for queue in table.
func (s *DatabaseSuite) partitionOf(schema, table, queue string) string {
	s.T().Helper()

	var partition string
	query := fmt.Sprintf(`SELECT tableoid::regclass::text FROM %q.%q WHERE queue_name = $1 LIMIT 1`, schema, table)
	s.Require().NoError(s.pool.QueryRow(s.ctx, query, queue).Scan(&partition))
	return partition
}

func (s *DatabaseSuite) insertTask(schema, queue string) error {
	query := fmt.Sprintf(`INSERT INTO %q.task_queues (queue_name, id, seq, priority, type, payload)
		VALUES ($1, 1, 1, 0, 't', ''::bytea)`, schema)
	_, err := s.pool.Exec(s.ctx, query, queue)
	return err
}

func (s *DatabaseSuite) insertDeadLetter(schema, queue string) error {
	query := fmt.Sprintf(`INSERT INTO %q.dead_letters (queue_name, id, seq, priority, type, payload, reason)
		VALUES ($1, 1, 1, 0, 't', ''::bytea, 'boom')`, schema)
	_, err := s.pool.Exec(s.ctx, query, queue)
	return err
}

func (s *DatabaseSuite) TestAddQueuePartitionRoutesRows() {
	const schema = "tq_partition_routes"
	s.Require().NoError(RollOut(s.ctx, s.connStr, schema))

	s.Require().NoError(AddQueuePartition(s.ctx, s.connStr, schema, "email"))
	s.True(s.tableExists(schema, "task_queues_q_email"))
	s.True(s.tableExists(schema, "dead_letters_q_email"))

	s.Require().NoError(s.insertTask(schema, "email"))
	s.Require().NoError(s.insertDeadLetter(schema, "email"))
	s.Require().NoError(s.insertTask(schema, "other"))
	s.Require().NoError(s.insertDeadLetter(schema, "other"))

	s.Equal(schema+".task_queues_q_email", s.partitionOf(schema, "task_queues", "email"))
	s.Equal(schema+".dead_letters_q_email", s.partitionOf(schema, "dead_letters", "email"))
	s.Equal(schema+".task_queues_default", s.partitionOf(schema, "task_queues", "other"))
	s.Equal(schema+".dead_letters_default", s.partitionOf(schema, "dead_letters", "other"))
}

// The default queue is named "default"; its partition must not clash with
// the catch-all default partition.
func (s *DatabaseSuite) TestAddQueuePartitionForQueueNamedDefault() {
	const schema = "tq_partition_default"
	s.Require().NoError(RollOut(s.ctx, s.connStr, schema))

	s.Require().NoError(AddQueuePartition(s.ctx, s.connStr, schema, "default"))

	s.Require().NoError(s.insertTask(schema, "default"))
	s.Equal(schema+".task_queues_q_default", s.partitionOf(schema, "task_queues", "default"))
}

func (s *DatabaseSuite) TestAddQueuePartitionMixedCaseSchemaAndQueue() {
	const schema = "TqPartition_Mixed"
	s.Require().NoError(RollOut(s.ctx, s.connStr, schema))

	s.Require().NoError(AddQueuePartition(s.ctx, s.connStr, schema, "Email's"))

	s.True(s.tableExists(schema, "task_queues_q_Email's"))
	s.True(s.tableExists(schema, "dead_letters_q_Email's"))
	s.Require().NoError(s.insertTask(schema, "Email's"))
}

func (s *DatabaseSuite) TestAddQueuePartitionTwiceFails() {
	const schema = "tq_partition_twice"
	s.Require().NoError(RollOut(s.ctx, s.connStr, schema))

	s.Require().NoError(AddQueuePartition(s.ctx, s.connStr, schema, "email"))
	s.Error(AddQueuePartition(s.ctx, s.connStr, schema, "email"))
}

// Rows already in the default partition block the partition; the transaction
// must leave neither partition behind.
func (s *DatabaseSuite) TestAddQueuePartitionFailsWhenDefaultHoldsRows() {
	const schema = "tq_partition_used"
	s.Require().NoError(RollOut(s.ctx, s.connStr, schema))
	s.Require().NoError(s.insertDeadLetter(schema, "email"))

	s.Error(AddQueuePartition(s.ctx, s.connStr, schema, "email"))

	s.False(s.tableExists(schema, "task_queues_q_email"))
	s.False(s.tableExists(schema, "dead_letters_q_email"))
}

func (s *DatabaseSuite) TestAddQueuePartitionNameLength() {
	const schema = "tq_partition_length"
	s.Require().NoError(RollOut(s.ctx, s.connStr, schema))

	longest := strings.Repeat("a", 63-len("dead_letters_q_"))
	s.Require().NoError(AddQueuePartition(s.ctx, s.connStr, schema, longest))
	s.True(s.tableExists(schema, "dead_letters_q_"+longest))

	tooLong := longest + "b"
	s.ErrorContains(AddQueuePartition(s.ctx, s.connStr, schema, tooLong), "too long")
	s.False(s.tableExists(schema, "task_queues_q_"+tooLong))
}

func (s *DatabaseSuite) TestAddQueuePartitionRejectsEmptyArgs() {
	s.Error(AddQueuePartition(s.ctx, s.connStr, "", "email"))
	s.Error(AddQueuePartition(s.ctx, s.connStr, testSchema, ""))
}

func (s *DatabaseSuite) TestRollDownDropsPartitions() {
	const schema = "tq_partition_down"
	s.Require().NoError(RollOut(s.ctx, s.connStr, schema))
	s.Require().NoError(AddQueuePartition(s.ctx, s.connStr, schema, "email"))

	s.Require().NoError(RollDown(s.ctx, s.connStr, schema))

	for _, table := range []string{"task_queues_q_email", "dead_letters_q_email", "task_queues_default", "dead_letters_default"} {
		s.False(s.tableExists(schema, table))
	}

	// The function must be dropped too, or rolling out again would fail on it.
	s.Error(AddQueuePartition(s.ctx, s.connStr, schema, "email"))
	s.Require().NoError(RollOut(s.ctx, s.connStr, schema))
	s.Require().NoError(AddQueuePartition(s.ctx, s.connStr, schema, "email"))
}
