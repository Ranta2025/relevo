package relevo

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// OutboxStats is a snapshot of the outbox, read from the database.
type OutboxStats struct {
	// Pending counts events not yet delivered, including those waiting for a retry or leased by a worker.
	Pending int64
	// Due counts pending events ready to be claimed now. A Due value that keeps growing means the
	// relay is not keeping up (or is not running).
	Due int64
	// Dead counts events that gave up. They need a human.
	Dead int64
	// OldestPendingAge is how long the oldest pending event has been waiting since it was
	// published, retries included. Zero when nothing is pending. It is the best single signal of lag.
	OldestPendingAge time.Duration
}

// Stats reads a snapshot of the outbox. It reads the source of truth, so it is correct with any
// number of relay processes. It touches only PENDING and DEAD rows (both partially indexed), never
// the SENT history.
func Stats(ctx context.Context, pool *pgxpool.Pool) (OutboxStats, error) {
	var s OutboxStats
	var ageSeconds float64
	err := pool.QueryRow(ctx, `
		SELECT
		  (SELECT count(*) FROM relevo_outbox WHERE status = 'PENDING'),
		  (SELECT count(*) FROM relevo_outbox WHERE status = 'PENDING' AND next_attempt_at <= now()),
		  (SELECT count(*) FROM relevo_outbox WHERE status = 'DEAD'),
		  COALESCE((SELECT extract(epoch FROM now() - min(created_at))
		              FROM relevo_outbox WHERE status = 'PENDING'), 0)`).
		Scan(&s.Pending, &s.Due, &s.Dead, &ageSeconds)
	if err != nil {
		return OutboxStats{}, fmt.Errorf("relevo: stats: %w", err)
	}
	s.OldestPendingAge = time.Duration(ageSeconds * float64(time.Second))
	return s, nil
}
