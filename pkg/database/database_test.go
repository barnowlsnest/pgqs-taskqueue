package database

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/suite"
	tcpostgres "github.com/testcontainers/testcontainers-go/modules/postgres"
)

const testSchema = "tq_tenant_a"

type DatabaseSuite struct {
	suite.Suite
	ctx       context.Context
	container *tcpostgres.PostgresContainer
	connStr   string
	pool      *pgxpool.Pool
}

func TestDatabaseSuite(t *testing.T) {
	suite.Run(t, new(DatabaseSuite))
}

func (s *DatabaseSuite) SetupSuite() {
	s.ctx = context.Background()

	ctr, err := tcpostgres.Run(s.ctx, "postgres:16-alpine",
		tcpostgres.WithDatabase("taskqueue_test"),
		tcpostgres.WithUsername("taskqueue"),
		tcpostgres.WithPassword("taskqueue"),
		tcpostgres.BasicWaitStrategies(),
	)
	s.Require().NoError(err)
	s.container = ctr

	connStr, err := ctr.ConnectionString(s.ctx, "sslmode=disable")
	s.Require().NoError(err)
	s.connStr = connStr

	pool, err := pgxpool.New(s.ctx, connStr)
	s.Require().NoError(err)
	s.pool = pool
	s.Require().NoError(pool.Ping(s.ctx))
}

func (s *DatabaseSuite) TearDownSuite() {
	if s.pool != nil {
		s.pool.Close()
	}
	if s.container != nil {
		shutdownCtx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		s.Require().NoError(s.container.Terminate(shutdownCtx))
	}
}

func (s *DatabaseSuite) TestRollOutCreatesTablesInTargetSchema() {
	s.Require().NoError(RollOut(s.ctx, s.connStr, testSchema))
	s.Require().NoError(RollOut(s.ctx, s.connStr, testSchema))

	for _, table := range []string{"taskqueue_tasks", "taskqueue_dead_letters"} {
		s.True(s.tableExists(testSchema, table))
		s.False(s.tableExists("public", table))
	}
}

func (s *DatabaseSuite) TestRollOutRejectsEmptySchema() {
	s.Require().Error(RollOut(s.ctx, s.connStr, ""))
}

func (s *DatabaseSuite) TestRollDownRemovesTablesFromTargetSchema() {
	const schema = "tq_tenant_down"

	s.Require().NoError(RollOut(s.ctx, s.connStr, schema))
	s.Require().NoError(RollDown(s.ctx, s.connStr, schema))
	s.Require().NoError(RollDown(s.ctx, s.connStr, schema))

	s.False(s.tableExists(schema, "taskqueue_tasks"))
	s.False(s.tableExists(schema, "taskqueue_dead_letters"))
}

// Mixed-case names must not be case-folded on the way to the migrations.
func (s *DatabaseSuite) TestRollOutAndDownKeepMixedCaseSchema() {
	const schema = "TqTenant_Mixed"

	s.Require().NoError(RollOut(s.ctx, s.connStr, schema))
	s.Require().NoError(RollOut(s.ctx, s.connStr, schema))
	for _, table := range []string{"taskqueue_tasks", "taskqueue_dead_letters"} {
		s.True(s.tableExists(schema, table))
		s.False(s.tableExists("tqtenant_mixed", table))
	}

	s.Require().NoError(RollDown(s.ctx, s.connStr, schema))
	s.False(s.tableExists(schema, "taskqueue_tasks"))
	s.False(s.tableExists(schema, "taskqueue_dead_letters"))
}

func (s *DatabaseSuite) TestRollDownRejectsEmptySchema() {
	s.Require().Error(RollDown(s.ctx, s.connStr, ""))
}

func (s *DatabaseSuite) tableExists(schema, table string) bool {
	var exists bool
	err := s.pool.QueryRow(s.ctx,
		"SELECT EXISTS (SELECT 1 FROM information_schema.tables WHERE table_schema = $1 AND table_name = $2)",
		schema, table,
	).Scan(&exists)
	s.Require().NoError(err)

	return exists
}
