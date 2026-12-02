package postgres_test

import (
	"context"
	"io/fs"
	"sync"
	"testing"

	"github.com/paperrollbot/boxoffice/internal/pgtest"
	"github.com/paperrollbot/boxoffice/internal/postgres"
	"github.com/paperrollbot/boxoffice/migrations"
)

func TestMain(m *testing.M) { pgtest.Main(m) }

// Simulates a rolling deploy: several instances boot at once and all try to
// migrate the same empty database.
func TestMigrate_ConcurrentInstancesApplyEachMigrationOnce(t *testing.T) {
	pool := pgtest.NewEmptyDB(t)
	ctx := context.Background()

	const instances = 5
	errs := make([]error, instances)
	var wg sync.WaitGroup
	for i := range instances {
		wg.Go(func() {
			errs[i] = postgres.Migrate(ctx, pool, migrations.FS)
		})
	}
	wg.Wait()

	for i, err := range errs {
		if err != nil {
			t.Fatalf("instance %d: migrate: %v", i, err)
		}
	}

	var applied int
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM schema_migrations").Scan(&applied); err != nil {
		t.Fatal(err)
	}
	files, err := fs.Glob(migrations.FS, "*.sql")
	if err != nil {
		t.Fatal(err)
	}
	if applied != len(files) {
		t.Fatalf("schema_migrations has %d rows, want %d", applied, len(files))
	}
}
