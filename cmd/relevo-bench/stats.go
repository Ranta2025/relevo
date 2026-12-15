package main

import (
	"errors"
	"fmt"
	"math"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
)

// percentile returns the nearest-rank p-th percentile (0..100) without reordering samples.
func percentile(samples []time.Duration, p float64) time.Duration {
	if len(samples) == 0 {
		return 0
	}
	s := append([]time.Duration(nil), samples...)
	sort.Slice(s, func(i, j int) bool { return s[i] < s[j] })
	rank := int(math.Ceil(p / 100 * float64(len(s))))
	if rank < 1 {
		rank = 1
	}
	if rank > len(s) {
		rank = len(s)
	}
	return s[rank-1]
}

// verdict classifies one step of the ramp:
//   - generator-limited: the publishers could not even offer 90% of the target rate, so the step
//     measures the load generator, not the relay;
//   - saturated: the relay did not keep the pace. Either 1% or more of what was published was
//     still undelivered when the drain period ended, or it needed more than 25% extra time beyond
//     the publishing window to deliver it (elapsed runs until the last delivery). Judging by the
//     window alone would blame a poll interval for events that were merely waiting for the next
//     tick; judging only by "fully drained" would call a relay that caught up with the help of the
//     drain period healthy;
//   - ok otherwise.
func verdict(target, published, delivered int, window, elapsed time.Duration) string {
	offered := float64(published) / window.Seconds()
	switch {
	case offered < 0.9*float64(target):
		return "generator-limited"
	case delivered*100 <= published*99, elapsed > window+window/4:
		return "saturated"
	}
	return "ok"
}

func parseRates(s string) ([]int, error) {
	var out []int
	for _, f := range strings.Split(s, ",") {
		n, err := strconv.Atoi(strings.TrimSpace(f))
		if err != nil || n <= 0 {
			return nil, fmt.Errorf("invalid rate %q: want a positive integer", f)
		}
		out = append(out, n)
	}
	return out, nil
}

// checkDSN refuses a user-supplied database that does not look disposable: every step runs
// TRUNCATE relevo_outbox, which would delete real pending events. No DSN means the tool starts its
// own container and there is nothing to protect.
func checkDSN(dsn string, allowTruncate bool) error {
	if dsn == "" {
		return nil
	}
	cfg, err := pgx.ParseConfig(dsn)
	if err != nil {
		return fmt.Errorf("invalid -dsn: %w", err)
	}
	name := strings.ToLower(cfg.Database)
	if allowTruncate || strings.Contains(name, "bench") || strings.Contains(name, "test") {
		return nil
	}
	return fmt.Errorf("refusing to run: every step runs TRUNCATE relevo_outbox and the database %q does not "+
		"look disposable (its name should contain \"bench\" or \"test\"); use a dedicated database or pass -allow-truncate", cfg.Database)
}

// validate rejects configurations that would print a table of zeros or NaN as if it were a result.
func validate(c config) error {
	switch {
	case c.publishers < 1:
		return errors.New("-publishers must be at least 1")
	case c.duration <= 0:
		return errors.New("-duration must be positive")
	case c.drain < 0:
		return errors.New("-drain must not be negative")
	case c.work < 0:
		return errors.New("-work must not be negative")
	case c.batch < 1:
		return errors.New("-batch must be at least 1")
	case c.interval <= 0 || c.fallback <= 0:
		return errors.New("-interval and -fallback must be positive")
	}
	for _, r := range c.rates {
		if r < c.publishers {
			return fmt.Errorf("rate %d/s is below the number of publishers (%d): it would offer no events", r, c.publishers)
		}
	}
	return nil
}
