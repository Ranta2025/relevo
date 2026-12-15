package relevo

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// schema is idempotent; a fresh install validates every CHECK from day one.
const schema = `
CREATE TABLE IF NOT EXISTS relevo_outbox (
  id              uuid        PRIMARY KEY DEFAULT gen_random_uuid(),
  topic           text        NOT NULL,
  dedup_key       text,
  payload         jsonb       NOT NULL,
  status          text        NOT NULL DEFAULT 'PENDING'
                  CHECK (status IN ('PENDING', 'SENT', 'DEAD')),
  attempts        integer     NOT NULL DEFAULT 0 CHECK (attempts >= 0),
  claims          integer     NOT NULL DEFAULT 0 CHECK (claims >= 0),
  next_attempt_at timestamptz NOT NULL DEFAULT now(),
  last_error      text,
  sent_at         timestamptz,
  created_at      timestamptz NOT NULL DEFAULT now(),
  updated_at      timestamptz NOT NULL DEFAULT now(),
  CONSTRAINT relevo_sent_has_time CHECK (status <> 'SENT' OR sent_at IS NOT NULL),
  CONSTRAINT relevo_dead_has_error CHECK (status <> 'DEAD' OR last_error IS NOT NULL)
);
ALTER TABLE relevo_outbox ADD COLUMN IF NOT EXISTS claims integer NOT NULL DEFAULT 0 CHECK (claims >= 0);
CREATE UNIQUE INDEX IF NOT EXISTS relevo_outbox_dedup
  ON relevo_outbox (topic, dedup_key) WHERE dedup_key IS NOT NULL;
CREATE INDEX IF NOT EXISTS relevo_outbox_due
  ON relevo_outbox (next_attempt_at) WHERE status = 'PENDING';
CREATE INDEX IF NOT EXISTS relevo_outbox_dead
  ON relevo_outbox (created_at) WHERE status = 'DEAD';

CREATE TABLE IF NOT EXISTS relevo_processed (
  consumer     text        NOT NULL,
  event_id     text        NOT NULL,
  processed_at timestamptz NOT NULL DEFAULT clock_timestamp(),
  PRIMARY KEY (consumer, event_id)
);
ALTER TABLE relevo_processed ALTER COLUMN processed_at SET DEFAULT clock_timestamp();
CREATE INDEX IF NOT EXISTS relevo_processed_at ON relevo_processed (processed_at);
`

// advisoryKey serialises concurrent Migrate calls (CREATE ... IF NOT EXISTS can race).
const advisoryKey int64 = 7261_0001

// migrateLockWait bounds the wait for the migration lock when the caller gave no deadline.
var migrateLockWait = 30 * time.Second

// Migrate creates the outbox table if it does not exist. Safe to call on every start.
func Migrate(ctx context.Context, pool *pgxpool.Pool) error {
	if _, ok := ctx.Deadline(); !ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, migrateLockWait)
		defer cancel()
	}
	conn, err := pool.Acquire(ctx)
	if err != nil {
		return fmt.Errorf("relevo: migrate: %w", err)
	}
	defer conn.Release()

	if _, err := conn.Exec(ctx, `SELECT pg_advisory_lock($1)`, advisoryKey); err != nil {
		return fmt.Errorf("relevo: migrate lock: %w", err)
	}
	defer func() {
		// Own short deadline: the caller's may already be spent, and an unbounded unlock could hang.
		uctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, _ = conn.Exec(uctx, `SELECT pg_advisory_unlock($1)`, advisoryKey)
	}()

	if _, err := conn.Exec(ctx, schema); err != nil {
		return fmt.Errorf("relevo: migrate: %w", err)
	}
	return nil
}
