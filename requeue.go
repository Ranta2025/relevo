package relevo

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
)

// Querier is what ListDead and Requeue need: a *pgxpool.Pool, a pgx.Conn or a pgx.Tx.
type Querier interface {
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

// DeadEvent is an event that gave up, as ListDead reports it.
type DeadEvent struct {
	ID        string
	Topic     string
	Payload   json.RawMessage
	LastError string
	Attempts  int
	CreatedAt time.Time
	// DiedAt is when the row was last written, which for a DEAD event is when it gave up.
	DiedAt time.Time
}

// ListDead returns the DEAD events, oldest first, at most limit of them (0 means no limit).
//
// Look before you requeue: DEAD can mean "never delivered" or, when it happened on the last
// attempt after a lost confirmation, "delivered but never recorded". Check the receiver first.
func ListDead(ctx context.Context, db Querier, limit int) ([]DeadEvent, error) {
	rows, err := db.Query(ctx, `
		SELECT id::text, topic, payload, coalesce(last_error, ''), attempts, created_at, updated_at
		  FROM relevo_outbox
		 WHERE status = 'DEAD'
		 ORDER BY created_at, id
		 LIMIT CASE WHEN $1 > 0 THEN $1 END`, limit)
	if err != nil {
		return nil, fmt.Errorf("relevo: list dead: %w", err)
	}
	defer rows.Close()
	var out []DeadEvent
	for rows.Next() {
		var d DeadEvent
		if err := rows.Scan(&d.ID, &d.Topic, &d.Payload, &d.LastError, &d.Attempts, &d.CreatedAt, &d.DiedAt); err != nil {
			return nil, fmt.Errorf("relevo: list dead: %w", err)
		}
		out = append(out, d)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("relevo: list dead: %w", err)
	}
	return out, nil
}

// Requeue puts DEAD events back in the queue and returns how many it requeued. Each one becomes
// PENDING with its attempts reset, its last error cleared and an attempt due right now, and a relay
// listening with ListenNotify is woken up. Events that are not DEAD, and ids that do not exist,
// are ignored and left untouched. A malformed id fails the whole call and requeues nothing.
//
// The claims counter (the fencing token) is bumped, so the outcome of any delivery of an older
// claim that is still in flight is discarded instead of overwriting the requeued event. Pass a
// pgx.Tx to make the requeue part of a larger transaction; the wake-up is then sent on commit.
func Requeue(ctx context.Context, db Querier, ids ...string) (int64, error) {
	if len(ids) == 0 {
		return 0, nil
	}
	var n int64
	err := db.QueryRow(ctx, `
		WITH r AS (
		  UPDATE relevo_outbox
		     SET status = 'PENDING', attempts = 0, claims = claims + 1,
		         last_error = NULL, next_attempt_at = now(), updated_at = now()
		   WHERE id = ANY($1::uuid[]) AND status = 'DEAD'
		  RETURNING 1)
		SELECT count(*), coalesce(max(pg_notify($2, '')::text), '') FROM r`,
		ids, notifyChannel).Scan(&n, new(string))
	if err != nil {
		return 0, fmt.Errorf("relevo: requeue: %w", err)
	}
	return n, nil
}
