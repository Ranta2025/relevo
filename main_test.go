package relevo_test

import (
	"context"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/testcontainers/testcontainers-go"
	tcpostgres "github.com/testcontainers/testcontainers-go/modules/postgres"
	"github.com/testcontainers/testcontainers-go/wait"
)

// testPool is shared by every test; one real Postgres container per test run.
var testPool *pgxpool.Pool

func TestMain(m *testing.M) {
	os.Exit(run(m))
}

func run(m *testing.M) int {
	ctx := context.Background()

	dsn := os.Getenv("RELEVO_TEST_DSN")
	if dsn != "" {
		// The tests TRUNCATE the outbox: refuse a database that does not look like a test one.
		cfg, err := pgx.ParseConfig(dsn)
		if err != nil {
			fmt.Fprintln(os.Stderr, "RELEVO_TEST_DSN:", err)
			return 1
		}
		if !strings.Contains(strings.ToLower(cfg.Database), "test") && os.Getenv("RELEVO_TEST_ALLOW_TRUNCATE") != "1" {
			fmt.Fprintf(os.Stderr, "refusing to run: database %q does not contain \"test\" and the tests TRUNCATE relevo_outbox; set RELEVO_TEST_ALLOW_TRUNCATE=1 to override\n", cfg.Database)
			return 1
		}
	}
	if dsn == "" {
		ctr, err := tcpostgres.Run(ctx, "postgres:16-alpine",
			tcpostgres.WithDatabase("relevo"),
			tcpostgres.WithUsername("relevo"),
			tcpostgres.WithPassword("relevo"),
			testcontainers.WithWaitStrategy(
				wait.ForLog("database system is ready to accept connections").
					WithOccurrence(2).WithStartupTimeout(90*time.Second)),
		)
		if err != nil {
			fmt.Fprintln(os.Stderr, "start postgres container:", err)
			return 1
		}
		defer func() { _ = ctr.Terminate(ctx) }()

		dsn, err = ctr.ConnectionString(ctx, "sslmode=disable")
		if err != nil {
			fmt.Fprintln(os.Stderr, "connection string:", err)
			return 1
		}
	}

	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		fmt.Fprintln(os.Stderr, "pool:", err)
		return 1
	}
	defer pool.Close()
	testPool = pool

	return m.Run()
}
