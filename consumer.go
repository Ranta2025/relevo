package relevo

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// ProcessOnce records that consumer has handled the event with this deliveryID (Delivery.ID) and
// reports whether this call was the first to do so.
//
// Call it inside the same transaction as the receiver's effect and apply the effect only when
// first is true. The mark and the effect then commit or roll back together: a delivery that is
// repeated (the relay is at-least-once) finds the mark and is skipped, and a failed attempt leaves
// no mark, so its retry still applies the effect.
//
// consumer names the receiver, so several receivers can handle the same event independently.
func ProcessOnce(ctx context.Context, tx pgx.Tx, consumer, deliveryID string) (first bool, err error) {
	if strings.TrimSpace(consumer) == "" || strings.TrimSpace(deliveryID) == "" {
		return false, fmt.Errorf("%w: consumer and delivery id are required", ErrInvalidEvent)
	}
	tag, err := tx.Exec(ctx,
		`INSERT INTO relevo_processed (consumer, event_id) VALUES ($1, $2)
		 ON CONFLICT (consumer, event_id) DO NOTHING`, consumer, deliveryID)
	if err != nil {
		return false, fmt.Errorf("relevo: process once: %w", err)
	}
	return tag.RowsAffected() == 1, nil
}

// PurgeProcessed deletes dedup marks older than olderThan and returns how many were removed. Keep
// olderThan well above the longest time an event can still be redelivered (lease plus retry
// window), otherwise a late duplicate would be applied again.
func PurgeProcessed(ctx context.Context, pool *pgxpool.Pool, olderThan time.Duration) (int64, error) {
	if olderThan <= 0 {
		return 0, errors.New("relevo: purge age must be positive")
	}
	tag, err := pool.Exec(ctx,
		`DELETE FROM relevo_processed WHERE processed_at < now() - make_interval(secs => $1)`,
		olderThan.Seconds())
	if err != nil {
		return 0, fmt.Errorf("relevo: purge processed: %w", err)
	}
	return tag.RowsAffected(), nil
}
