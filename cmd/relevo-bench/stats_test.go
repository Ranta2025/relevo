package main

import (
	"strings"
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
		{"exactly 1% undelivered counts as saturated", 500, 1000, 990, 2 * time.Second, 2 * time.Second, "saturated"},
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

func TestCheckDSNRefusesADatabaseThatDoesNotLookDisposable(t *testing.T) {
	ok := []string{
		"", // no DSN: the tool starts its own container
		"postgres://u:p@localhost:5432/relevo_bench?sslmode=disable",
		"postgres://u:p@localhost:5432/MyTestDB",
		"postgresql://u:p@db.internal/benchmark",
	}
	for _, d := range ok {
		if err := checkDSN(d, false); err != nil {
			t.Errorf("checkDSN(%q) = %v, want nil", d, err)
		}
	}
	for _, d := range []string{
		"postgres://u:p@prod-db:5432/app",
		"postgres://u:p@localhost/relevo",
		"postgres://u:p@localhost/postgres",
	} {
		err := checkDSN(d, false)
		if err == nil || !strings.Contains(err.Error(), "TRUNCATE") {
			t.Errorf("checkDSN(%q) = %v, want a refusal that names the TRUNCATE", d, err)
		}
	}
}

func TestCheckDSNAllowTruncateOverridesTheGuardButNotABrokenDSN(t *testing.T) {
	if err := checkDSN("postgres://u:p@prod-db/app", true); err != nil {
		t.Errorf("override ignored: %v", err)
	}
	if err := checkDSN("not a dsn ::::", true); err == nil {
		t.Error("an unparseable DSN was accepted")
	}
}

func goodConfig() config {
	return config{rates: []int{50, 500}, duration: 8 * time.Second, drain: 5 * time.Second, work: 2 * time.Millisecond,
		batch: 10, interval: time.Second, fallback: 5 * time.Second, publishers: 8}
}

func TestValidateAcceptsTheDefaultsAndRejectsNonsense(t *testing.T) {
	if err := validate(goodConfig()); err != nil {
		t.Fatalf("defaults rejected: %v", err)
	}
	for name, mut := range map[string]func(*config){
		"zero publishers":       func(c *config) { c.publishers = 0 },
		"zero duration":         func(c *config) { c.duration = 0 },
		"negative drain":        func(c *config) { c.drain = -time.Second },
		"negative work":         func(c *config) { c.work = -1 },
		"zero batch":            func(c *config) { c.batch = 0 },
		"zero interval":         func(c *config) { c.interval = 0 },
		"zero fallback":         func(c *config) { c.fallback = 0 },
		"rate below publishers": func(c *config) { c.rates = []int{3} }, // 3/s over 8 publishers offers nothing
	} {
		c := goodConfig()
		mut(&c)
		if err := validate(c); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}
