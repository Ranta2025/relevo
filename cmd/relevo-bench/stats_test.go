package main

import (
	"testing"
	"time"
)

func ms(n int) time.Duration { return time.Duration(n) * time.Millisecond }

func TestPercentilePicksTheNearestRank(t *testing.T) {
	samples := []time.Duration{ms(50), ms(10), ms(40), ms(20), ms(30)} // unsorted on purpose
	for p, want := range map[float64]time.Duration{50: ms(30), 99: ms(50), 100: ms(50), 0: ms(10), 20: ms(10), 21: ms(20)} {
		if got := percentile(samples, p); got != want {
			t.Errorf("p%.0f = %v, want %v", p, got, want)
		}
	}
	if got := percentile(nil, 50); got != 0 {
		t.Errorf("percentile of no samples = %v, want 0", got)
	}
}

func TestPercentileDoesNotReorderTheCallersSlice(t *testing.T) {
	samples := []time.Duration{ms(3), ms(1), ms(2)}
	_ = percentile(samples, 50)
	if samples[0] != ms(3) || samples[1] != ms(1) || samples[2] != ms(2) {
		t.Fatalf("input was reordered: %v", samples)
	}
}

func TestVerdict(t *testing.T) {
	cases := []struct {
		name                 string
		target               int
		published, delivered int
		duration, elapsed    time.Duration
		want                 string
	}{
		{"keeps up", 500, 5000, 5000, 10 * time.Second, 10 * time.Second, "ok"},
		{"drained within a quarter of extra time", 500, 5000, 5000, 10 * time.Second, 12 * time.Second, "ok"},
		{"fully drained but only after 60% extra time", 500, 5000, 5000, 10 * time.Second, 16 * time.Second, "saturated"},
		{"a few left after the drain is fine", 500, 5000, 4960, 10 * time.Second, 10 * time.Second, "ok"},
		{"2% still undrained after the drain is saturated", 500, 5000, 4900, 10 * time.Second, 10 * time.Second, "saturated"},
		{"backlog grows", 500, 5000, 3000, 10 * time.Second, 15 * time.Second, "saturated"},
		{"generator cannot reach the target", 20000, 100000, 100000, 10 * time.Second, 10 * time.Second, "generator-limited"},
		{"generator-limited wins over saturation", 20000, 100000, 40000, 10 * time.Second, 15 * time.Second, "generator-limited"},
	}
	for _, c := range cases {
		if got := verdict(c.target, c.published, c.delivered, c.duration, c.elapsed); got != c.want {
			t.Errorf("%s: verdict = %q, want %q", c.name, got, c.want)
		}
	}
}

func TestParseRates(t *testing.T) {
	got, err := parseRates("50, 500,5000")
	if err != nil || len(got) != 3 || got[0] != 50 || got[2] != 5000 {
		t.Fatalf("parseRates = %v, %v", got, err)
	}
	for _, bad := range []string{"", "x", "10,-5", "0"} {
		if _, err := parseRates(bad); err == nil {
			t.Errorf("parseRates(%q) accepted", bad)
		}
	}
}
