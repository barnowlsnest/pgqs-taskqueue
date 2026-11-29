package database

import (
	"context"
	"net/url"
	"os"
	"testing"
	"time"

	"github.com/barnowlsnest/pgqs-harness/v2/postgres"
	"github.com/doug-martin/goqu/v9"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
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

// testPostgresImage is the image the suite runs against. CI sets
// PGQS_TEST_POSTGRES_IMAGE to cover every supported major version; locally it
// defaults to the minimum supported one.
func testPostgresImage() string {
	if image := os.Getenv("PGQS_TEST_POSTGRES_IMAGE"); image != "" {
		return image
	}
	return "postgres:16-alpine"
}

func TestDatabaseSuite(t *testing.T) {
	suite.Run(t, new(DatabaseSuite))
}

func (s *DatabaseSuite) SetupSuite() {
	s.ctx = context.Background()

	ctr, err := tcpostgres.Run(s.ctx, testPostgresImage(),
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
	s.Require().NoError(s.rollOut(testSchema))
	s.Require().NoError(s.rollOut(testSchema))

	for _, table := range []string{"task_queues", "dead_letters"} {
		s.True(s.tableExists(testSchema, table))
		s.False(s.tableExists("public", table))
	}
}

func (s *DatabaseSuite) TestRollDownRemovesTablesFromTargetSchema() {
	const schema = "tq_tenant_down"

	s.Require().NoError(s.rollOut(schema))
	s.Require().NoError(s.rollDown(schema))
	s.Require().NoError(s.rollDown(schema))

	s.False(s.tableExists(schema, "task_queues"))
	s.False(s.tableExists(schema, "dead_letters"))
}

// Mixed-case names must not be case-folded on the way to the migrations.
func (s *DatabaseSuite) TestRollOutAndDownKeepMixedCaseSchema() {
	const schema = "TqTenant_Mixed"

	s.Require().NoError(s.rollOut(schema))
	s.Require().NoError(s.rollOut(schema))
	for _, table := range []string{"task_queues", "dead_letters"} {
		s.True(s.tableExists(schema, table))
		s.False(s.tableExists("tqtenant_mixed", table))
	}

	s.Require().NoError(s.rollDown(schema))
	s.False(s.tableExists(schema, "task_queues"))
	s.False(s.tableExists(schema, "dead_letters"))
}

// Negative id, seq or priority would fail every unsigned scan of the row, so
// both tables must reject them.
func (s *DatabaseSuite) TestRejectsNegativeUnsignedColumns() {
	const schema = "tq_tenant_unsigned"
	s.Require().NoError(s.rollOut(schema))

	extra := map[string]goqu.Record{
		"task_queues":  {},
		"dead_letters": {"reason": ""},
	}
	for table, cols := range extra {
		for _, col := range []string{"id", "seq", "priority"} {
			s.Run(table+"/"+col, func() {
				row := goqu.Record{"queue_name": "q", "id": 1, "seq": 1, "priority": 1, "type": "t", "payload": []byte{}}
				for k, v := range cols {
					row[k] = v
				}
				row[col] = -1
				sql, args, err := postgres.SQL().Insert(goqu.S(schema).Table(table)).Rows(row).Prepared(true).ToSQL()
				s.Require().NoError(err)

				_, err = s.pool.Exec(s.ctx, sql, args...)

				var pgErr *pgconn.PgError
				s.Require().ErrorAs(err, &pgErr)
				s.Equal("23514", pgErr.Code, "check_violation")
			})
		}
	}
}

// rollOut creates schema, since RollOut leaves that to the caller, and migrates
// into it through the URL's search_path.
func (s *DatabaseSuite) rollOut(schema string) error {
	s.T().Helper()
	if _, err := s.pool.Exec(s.ctx, "CREATE SCHEMA IF NOT EXISTS "+pgx.Identifier{schema}.Sanitize()); err != nil {
		return err
	}

	return RollOut(s.ctx, s.schemaURL(schema))
}

func (s *DatabaseSuite) rollDown(schema string) error {
	s.T().Helper()
	return RollDown(s.ctx, s.schemaURL(schema))
}

// schemaURL quotes schema in search_path so mixed-case names are not folded.
func (s *DatabaseSuite) schemaURL(schema string) string {
	s.T().Helper()
	u, err := url.Parse(s.connStr)
	s.Require().NoError(err)
	q := u.Query()
	q.Set("search_path", pgx.Identifier{schema}.Sanitize())
	u.RawQuery = q.Encode()

	return u.String()
}

func (s *DatabaseSuite) tableExists(schema, table string) bool {
	s.T().Helper()
	sql, args, err := postgres.SQL().From(goqu.S("information_schema").Table("tables")).
		Select(goqu.COUNT(goqu.Star())).
		Where(goqu.C("table_schema").Eq(schema), goqu.C("table_name").Eq(table)).
		Prepared(true).
		ToSQL()
	s.Require().NoError(err)

	var count int
	s.Require().NoError(s.pool.QueryRow(s.ctx, sql, args...).Scan(&count))
	return count > 0
}
