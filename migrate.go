package relevo

import (
	"context"
	"fmt"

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

CREATE TABLE IF NOT EXISTS relevo_processed (
  consumer     text        NOT NULL,
  event_id     text        NOT NULL,
  processed_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (consumer, event_id)
);
CREATE INDEX IF NOT EXISTS relevo_processed_at ON relevo_processed (processed_at);
`

// advisoryKey serialises concurrent Migrate calls (CREATE ... IF NOT EXISTS can race).
const advisoryKey int64 = 7261_0001

// Migrate creates the outbox table if it does not exist. Safe to call on every start.
func Migrate(ctx context.Context, pool *pgxpool.Pool) error {
	conn, err := pool.Acquire(ctx)
	if err != nil {
		return fmt.Errorf("relevo: migrate: %w", err)
	}
	defer conn.Release()

	if _, err := conn.Exec(ctx, `SELECT pg_advisory_lock($1)`, advisoryKey); err != nil {
		return fmt.Errorf("relevo: migrate lock: %w", err)
	}
	defer func() { _, _ = conn.Exec(context.WithoutCancel(ctx), `SELECT pg_advisory_unlock($1)`, advisoryKey) }()

	if _, err := conn.Exec(ctx, schema); err != nil {
		return fmt.Errorf("relevo: migrate: %w", err)
	}
	return nil
}
