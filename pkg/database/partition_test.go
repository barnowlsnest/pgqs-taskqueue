package database

import (
	"strings"

	"github.com/barnowlsnest/pgqs-harness/v2/postgres"
	"github.com/doug-martin/goqu/v9"
)

// partitionOf reports which partition holds the row for queue in table.
func (s *DatabaseSuite) partitionOf(schema, table, queue string) string {
	s.T().Helper()

	sql, args, err := postgres.SQL().From(goqu.S(schema).Table(table)).
		Select(goqu.L("tableoid::regclass::text")).
		Where(goqu.C("queue_name").Eq(queue)).
		Limit(1).
		Prepared(true).
		ToSQL()
	s.Require().NoError(err)

	var partition string
	s.Require().NoError(s.pool.QueryRow(s.ctx, sql, args...).Scan(&partition))
	return partition
}

func (s *DatabaseSuite) insertTask(schema, queue string) error {
	s.T().Helper()
	return s.insert(schema, "task_queues", goqu.Record{
		"queue_name": queue, "id": 1, "seq": 1, "priority": 0, "type": "t", "payload": []byte{},
	})
}

func (s *DatabaseSuite) insertDeadLetter(schema, queue string) error {
	s.T().Helper()
	return s.insert(schema, "dead_letters", goqu.Record{
		"queue_name": queue, "id": 1, "seq": 1, "priority": 0, "type": "t", "payload": []byte{}, "reason": "boom",
	})
}

func (s *DatabaseSuite) insert(schema, table string, row goqu.Record) error {
	s.T().Helper()
	sql, args, err := postgres.SQL().Insert(goqu.S(schema).Table(table)).Rows(row).Prepared(true).ToSQL()
	s.Require().NoError(err)

	_, err = s.pool.Exec(s.ctx, sql, args...)
	return err
}

func (s *DatabaseSuite) TestAddQueuePartitionRoutesRows() {
	const schema = "tq_partition_routes"
	s.Require().NoError(s.rollOut(schema))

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
	s.Require().NoError(s.rollOut(schema))

	s.Require().NoError(AddQueuePartition(s.ctx, s.connStr, schema, "default"))

	s.Require().NoError(s.insertTask(schema, "default"))
	s.Equal(schema+".task_queues_q_default", s.partitionOf(schema, "task_queues", "default"))
}

func (s *DatabaseSuite) TestAddQueuePartitionMixedCaseSchemaAndQueue() {
	const schema = "TqPartition_Mixed"
	s.Require().NoError(s.rollOut(schema))

	s.Require().NoError(AddQueuePartition(s.ctx, s.connStr, schema, "Email's"))

	s.True(s.tableExists(schema, "task_queues_q_Email's"))
	s.True(s.tableExists(schema, "dead_letters_q_Email's"))
	s.Require().NoError(s.insertTask(schema, "Email's"))
	s.Require().NoError(s.insertDeadLetter(schema, "Email's"))

	s.Equal(`"TqPartition_Mixed"."task_queues_q_Email's"`, s.partitionOf(schema, "task_queues", "Email's"))
	s.Equal(`"TqPartition_Mixed"."dead_letters_q_Email's"`, s.partitionOf(schema, "dead_letters", "Email's"))
}

func (s *DatabaseSuite) TestAddQueuePartitionTwiceFails() {
	const schema = "tq_partition_twice"
	s.Require().NoError(s.rollOut(schema))

	s.Require().NoError(AddQueuePartition(s.ctx, s.connStr, schema, "email"))
	s.ErrorContains(AddQueuePartition(s.ctx, s.connStr, schema, "email"), "already exists")
}

// Rows already in the default partition block the partition; the transaction
// must leave neither partition behind.
func (s *DatabaseSuite) TestAddQueuePartitionFailsWhenDefaultHoldsRows() {
	const schema = "tq_partition_used"
	s.Require().NoError(s.rollOut(schema))
	s.Require().NoError(s.insertDeadLetter(schema, "email"))

	s.ErrorContains(AddQueuePartition(s.ctx, s.connStr, schema, "email"), "would be violated by some row")

	s.False(s.tableExists(schema, "task_queues_q_email"))
	s.False(s.tableExists(schema, "dead_letters_q_email"))
}

func (s *DatabaseSuite) TestAddQueuePartitionNameLength() {
	const schema = "tq_partition_length"
	s.Require().NoError(s.rollOut(schema))

	longest := strings.Repeat("a", 63-len("dead_letters_q_"))
	s.Require().NoError(AddQueuePartition(s.ctx, s.connStr, schema, longest))
	s.True(s.tableExists(schema, "dead_letters_q_"+longest))

	tooLong := longest + "b"
	s.ErrorContains(AddQueuePartition(s.ctx, s.connStr, schema, tooLong), "too long")
	s.False(s.tableExists(schema, "task_queues_q_"+tooLong))
}

// The schema is rolled out first so the empty-queue error comes from the SQL
// function's own check, not from the function being missing.
func (s *DatabaseSuite) TestAddQueuePartitionRejectsEmptyArgs() {
	const schema = "tq_partition_empty"
	s.Require().NoError(s.rollOut(schema))

	s.ErrorContains(AddQueuePartition(s.ctx, s.connStr, "", "email"), "target schema is required")
	s.ErrorContains(AddQueuePartition(s.ctx, s.connStr, schema, ""), "queue name is required")
}

func (s *DatabaseSuite) TestRollDownDropsPartitions() {
	const schema = "tq_partition_down"
	s.Require().NoError(s.rollOut(schema))
	s.Require().NoError(AddQueuePartition(s.ctx, s.connStr, schema, "email"))

	s.Require().NoError(s.rollDown(schema))

	for _, table := range []string{"task_queues_q_email", "dead_letters_q_email", "task_queues_default", "dead_letters_default"} {
		s.False(s.tableExists(schema, table))
	}

	// The function must be dropped too, or rolling out again would fail on it.
	s.ErrorContains(AddQueuePartition(s.ctx, s.connStr, schema, "email"), "does not exist")
	s.Require().NoError(s.rollOut(schema))
	s.Require().NoError(AddQueuePartition(s.ctx, s.connStr, schema, "email"))
}
