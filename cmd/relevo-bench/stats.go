package main

import (
	"fmt"
	"math"
	"sort"
	"strconv"
	"strings"
	"time"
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
//   - saturated: after the drain period the relay still had not delivered 99% of what was
//     published, so the backlog was growing (delivered counts everything delivered by then; judging
//     by the publishing window alone would blame a poll interval for events that were merely
//     waiting for the next tick);
//   - ok otherwise.
func verdict(target, published, delivered int, window time.Duration) string {
	offered := float64(published) / window.Seconds()
	switch {
	case offered < 0.9*float64(target):
		return "generator-limited"
	case float64(delivered) < 0.99*float64(published):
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
