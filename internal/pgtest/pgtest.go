// Package pgtest gives every test its own freshly migrated PostgreSQL database.
//
// Tests run against real PostgreSQL because the guarantees this service makes
// (row locks, SKIP LOCKED, constraints) live in the database. A mock would let
// the most important tests pass for the wrong reasons.
//
// If TEST_DATABASE_URL is set (CI, docker compose) that server is used.
// Otherwise an embedded PostgreSQL is started for the test binary, so
// `go test ./...` works on a machine with nothing installed. The first run
// downloads the PostgreSQL binaries and caches them.
package pgtest

import (
	"bytes"
	"context"
	"fmt"
	"net"
	"net/url"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	embeddedpostgres "github.com/fergusstrange/embedded-postgres"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/paperrollbot/boxoffice/internal/postgres"
	"github.com/paperrollbot/boxoffice/migrations"
)

var (
	serverURL    string
	templateName string
	dbCounter    atomic.Int64

	// CREATE DATABASE ... TEMPLATE fails if another session is copying the
	// same template, so clones are made one at a time.
	cloneMu sync.Mutex
)

// Main starts PostgreSQL, prepares a migrated template database, runs the
// package's tests and cleans up. Call it from TestMain.
func Main(m *testing.M) {
	os.Exit(run(m))
}

func run(m *testing.M) int {
	ctx := context.Background()

	url, stop, err := startServer()
	if err != nil {
		fmt.Fprintln(os.Stderr, "pgtest: start postgres:", err)
		return 1
	}
	defer stop()
	serverURL = url

	// Unique per test binary so packages can share one TEST_DATABASE_URL
	// server while running in parallel.
	templateName = fmt.Sprintf("boxoffice_test_%d", os.Getpid())
	if err := createTemplate(ctx); err != nil {
		fmt.Fprintln(os.Stderr, "pgtest: create template:", err)
		return 1
	}
	defer adminExec(ctx, "DROP DATABASE IF EXISTS "+templateName+" WITH (FORCE)") //nolint:errcheck

	return m.Run()
}

// NewDB returns a pool connected to a new, fully migrated database that is
// dropped when the test finishes. Tests never share state.
func NewDB(t testing.TB) *pgxpool.Pool {
	t.Helper()
	return newDatabase(t, templateName)
}

// NewEmptyDB returns a pool to a new database with no schema at all, for
// testing the migrations themselves.
func NewEmptyDB(t testing.TB) *pgxpool.Pool {
	t.Helper()
	return newDatabase(t, "template0")
}

func newDatabase(t testing.TB, template string) *pgxpool.Pool {
	t.Helper()
	ctx := context.Background()
	name := fmt.Sprintf("%s_%d", templateName, dbCounter.Add(1))

	cloneMu.Lock()
	err := adminExec(ctx, fmt.Sprintf("CREATE DATABASE %s TEMPLATE %s", name, template))
	cloneMu.Unlock()
	if err != nil {
		t.Fatalf("create test database: %v", err)
	}

	pool, err := pgxpool.New(ctx, urlForDatabase(name))
	if err != nil {
		t.Fatalf("connect to test database: %v", err)
	}
	t.Cleanup(func() {
		pool.Close()
		if err := adminExec(context.Background(), "DROP DATABASE "+name+" WITH (FORCE)"); err != nil {
			t.Logf("drop test database %s: %v", name, err)
		}
	})
	return pool
}

func createTemplate(ctx context.Context) error {
	if err := adminExec(ctx, "CREATE DATABASE "+templateName); err != nil {
		return err
	}
	pool, err := postgres.Connect(ctx, urlForDatabase(templateName))
	if err != nil {
		return err
	}
	// The template must have no open connections before it can be cloned.
	defer pool.Close()
	return postgres.Migrate(ctx, pool, migrations.FS)
}

func adminExec(ctx context.Context, sql string) error {
	conn, err := pgx.Connect(ctx, serverURL)
	if err != nil {
		return err
	}
	defer conn.Close(ctx)
	_, err = conn.Exec(ctx, sql)
	return err
}

func urlForDatabase(name string) string {
	u, err := url.Parse(serverURL)
	if err != nil {
		panic(fmt.Sprintf("pgtest: invalid server URL: %v", err))
	}
	u.Path = "/" + name
	return u.String()
}

func startServer() (url string, stop func(), err error) {
	if url := os.Getenv("TEST_DATABASE_URL"); url != "" {
		return url, func() {}, nil
	}

	port, err := freePort()
	if err != nil {
		return "", nil, err
	}
	runtimeDir, err := os.MkdirTemp("", "boxoffice-pg-*")
	if err != nil {
		return "", nil, err
	}

	var logs bytes.Buffer
	db := embeddedpostgres.NewDatabase(embeddedpostgres.DefaultConfig().
		Version(embeddedpostgres.V17).
		Port(port).
		RuntimePath(runtimeDir).
		StartTimeout(60 * time.Second).
		Logger(&logs))

	if err := db.Start(); err != nil {
		os.RemoveAll(runtimeDir)
		return "", nil, fmt.Errorf("%w\n%s", err, logs.String())
	}

	url = fmt.Sprintf("postgres://postgres:postgres@localhost:%d/postgres?sslmode=disable", port)
	stop = func() {
		if err := db.Stop(); err != nil {
			fmt.Fprintln(os.Stderr, "pgtest: stop postgres:", err)
		}
		os.RemoveAll(runtimeDir)
	}
	return url, stop, nil
}

func freePort() (uint32, error) {
	l, err := net.Listen("tcp", "localhost:0")
	if err != nil {
		return 0, err
	}
	defer l.Close()
	return uint32(l.Addr().(*net.TCPAddr).Port), nil
}
