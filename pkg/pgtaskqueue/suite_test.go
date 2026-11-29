package pgtaskqueue

import (
	"context"
	"fmt"
	"net/url"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/barnowlsnest/go-asynctasklib/v2/pkg/taskqueue"
	"github.com/barnowlsnest/pgqs-harness/v2/postgres"
	"github.com/doug-martin/goqu/v9"
	"github.com/doug-martin/goqu/v9/exp"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/suite"
	tcpostgres "github.com/testcontainers/testcontainers-go/modules/postgres"

	"github.com/barnowlsnest/pgqs-taskqueue/pkg/database"
)

const (
	testSchema     = "tq_backend_main"
	testType       = "echo"
	testVisibility = time.Minute
)

// BackendSuite owns one shared Postgres container; each test works in its own
// logical queue inside the shared migrated schema.
type BackendSuite struct {
	suite.Suite
	ctx       context.Context
	container *tcpostgres.PostgresContainer
	connStr   string
	pool      *postgres.DBPool
	registry  *Registry
	queueSeq  atomic.Int64
	queueName string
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

func TestBackendSuite(t *testing.T) {
	suite.Run(t, new(BackendSuite))
}

func (s *BackendSuite) SetupSuite() {
	s.ctx = context.Background()

	ctr, err := tcpostgres.Run(s.ctx, testPostgresImage(),
		tcpostgres.WithDatabase("taskqueue_backend_test"),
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

	s.Require().NoError(s.rollOut(testSchema))

	s.registry = NewRegistry()
	s.Require().NoError(s.registry.Register(bytesCodec{typeName: testType}))
}

func (s *BackendSuite) TearDownSuite() {
	if s.pool != nil {
		s.pool.Close()
	}
	if s.container != nil {
		shutdownCtx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		s.Require().NoError(s.container.Terminate(shutdownCtx))
	}
}

func (s *BackendSuite) SetupTest() {
	s.queueName = fmt.Sprintf("q_%d", s.queueSeq.Add(1))
}

// newBackend builds a backend on the test's private queue in the main schema.
func (s *BackendSuite) newBackend(opts ...Option) *Backend {
	s.T().Helper()

	all := append([]Option{WithQueueName(s.queueName), WithRegistry(s.registry)}, opts...)
	backend, err := NewBackend(s.pool, testSchema, all...)
	s.Require().NoError(err)
	return backend
}

func echoTask(id, seq uint64, priority taskqueue.Priority, payload string) *BytesTask {
	return &BytesTask{
		id:       id,
		seq:      seq,
		priority: priority,
		typeName: testType,
		payload:  []byte(payload),
	}
}

// leasedRows counts rows holding a lease token for queue in schema.
func (s *BackendSuite) leasedRows(schema, queue string) int {
	s.T().Helper()

	return s.countRows(goqu.S(schema).Table(tasksTable),
		goqu.C(colQueueName).Eq(queue), goqu.C(colLeaseToken).IsNotNull())
}

// countRows counts the rows of table matching every condition.
func (s *BackendSuite) countRows(table exp.IdentifierExpression, where ...exp.Expression) int {
	s.T().Helper()

	sql, args, err := postgres.SQL().From(table).Select(goqu.COUNT(goqu.Star())).Where(where...).Prepared(true).ToSQL()
	s.Require().NoError(err)

	var count int
	s.Require().NoError(s.pool.QueryRow(s.ctx, sql, args...).Scan(&count))
	return count
}

// rollOut creates schema, since database.RollOut leaves that to the caller, and
// migrates into it through the URL's search_path, quoted so mixed-case names
// are not folded.
func (s *BackendSuite) rollOut(schema string) error {
	s.T().Helper()

	if _, err := s.pool.Exec(s.ctx, "CREATE SCHEMA IF NOT EXISTS "+pgx.Identifier{schema}.Sanitize()); err != nil {
		return err
	}

	u, err := url.Parse(s.connStr)
	if err != nil {
		return err
	}
	q := u.Query()
	q.Set("search_path", pgx.Identifier{schema}.Sanitize())
	u.RawQuery = q.Encode()

	return database.RollOut(s.ctx, u.String())
}
