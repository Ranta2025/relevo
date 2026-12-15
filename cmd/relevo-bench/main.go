// Command relevo-bench ramps the offered load against each relay strategy and reports throughput
// and end-to-end latency, so the choice between strategies rests on numbers from your own machine.
//
// delivered/s is everything delivered divided by the time until the last delivery; backlog is what
// was still undelivered when the drain period ended. Latency is measured from the moment a publisher stamps the event to the moment the Deliverer
// returns (for -deliverer nats, after JetStream acknowledged it). Postgres runs in Docker with its
// default settings (fsync on): read the numbers as a comparison between strategies, not as the
// capacity of a production server.
package main

import (
	"bufio"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/testcontainers/testcontainers-go"
	tcnats "github.com/testcontainers/testcontainers-go/modules/nats"
	tcpostgres "github.com/testcontainers/testcontainers-go/modules/postgres"
	"github.com/testcontainers/testcontainers-go/wait"

	"github.com/Ranta2025/relevo"
	"github.com/Ranta2025/relevo/natsdeliver"
)

type config struct {
	dsn        string
	rates      []int
	duration   time.Duration
	drain      time.Duration
	work       time.Duration
	batch      int
	interval   time.Duration
	fallback   time.Duration
	strategies []string
	deliverer  string
	publishers int
	allowTrunc bool
}

func main() { os.Exit(run()) }

func run() int {
	var ratesFlag, stratFlag string
	cfg := config{}
	flag.StringVar(&cfg.dsn, "dsn", "", "Postgres DSN; empty starts a postgres:16-alpine container")
	flag.StringVar(&ratesFlag, "rates", "50,500,2000,5000,10000,20000", "offered load steps, events per second")
	flag.DurationVar(&cfg.duration, "duration", 8*time.Second, "length of each step's publishing window")
	flag.DurationVar(&cfg.drain, "drain", 5*time.Second, "extra time to let the backlog drain after a step")
	flag.DurationVar(&cfg.work, "work", 2*time.Millisecond, "simulated delivery time per event (noop deliverer)")
	flag.IntVar(&cfg.batch, "batch", 10, "events claimed per run by each worker")
	flag.DurationVar(&cfg.interval, "interval", time.Second, "poll interval of poll and workersN")
	flag.DurationVar(&cfg.fallback, "fallback", 5*time.Second, "fallback poll interval of listenN")
	flag.StringVar(&stratFlag, "strategies", "poll,workers4,workers16,listen4", "poll | workersN | listenN, comma separated")
	flag.StringVar(&cfg.deliverer, "deliverer", "noop", "noop (sleeps -work) or nats (JetStream in a container)")
	flag.IntVar(&cfg.publishers, "publishers", 8, "concurrent publisher goroutines")
	flag.BoolVar(&cfg.allowTrunc, "allow-truncate", false, "allow -dsn to name a database whose name does not contain bench or test (every step TRUNCATEs relevo_outbox)")
	flag.Parse()

	var err error
	if cfg.rates, err = parseRates(ratesFlag); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 2
	}
	cfg.strategies = strings.Split(stratFlag, ",")
	for i := range cfg.strategies {
		cfg.strategies[i] = strings.TrimSpace(cfg.strategies[i])
		if _, err := strategyFor(cfg, cfg.strategies[i]); err != nil {
			fmt.Fprintln(os.Stderr, err)
			return 2
		}
	}
	if cfg.deliverer != "noop" && cfg.deliverer != "nats" {
		fmt.Fprintln(os.Stderr, "-deliverer must be noop or nats")
		return 2
	}
	if err := validate(cfg); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 2
	}
	if err := checkDSN(cfg.dsn, cfg.allowTrunc); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 2
	}

	ctx := context.Background()
	pool, version, cleanup, err := openPostgres(ctx, cfg.dsn)
	if err != nil {
		fmt.Fprintln(os.Stderr, "postgres:", err)
		return 1
	}
	defer cleanup()
	defer pool.Close()
	if err := relevo.Migrate(ctx, pool); err != nil {
		fmt.Fprintln(os.Stderr, "migrate:", err)
		return 1
	}

	var inner relevo.Deliverer
	var purge func()
	if cfg.deliverer == "nats" {
		inner, purge, cleanup, err = openNATS(ctx)
		if err != nil {
			fmt.Fprintln(os.Stderr, "nats:", err)
			return 1
		}
		defer cleanup()
	}

	printEnvironment(cfg, version)
	fmt.Println("| strategy | target/s | published/s | delivered/s | backlog | p50 | p99 | verdict |")
	fmt.Println("|---|---:|---:|---:|---:|---:|---:|---|")
	for _, name := range cfg.strategies {
		strat, _ := strategyFor(cfg, name)
		for _, rate := range cfg.rates {
			if purge != nil {
				purge()
			}
			r, err := runStep(ctx, cfg, pool, inner, strat, rate)
			if err != nil {
				fmt.Fprintf(os.Stderr, "step %s @ %d/s failed: %v\n", name, rate, err)
				return 1 // deferred teardown (containers, pool) still runs
			}
			v := verdict(rate, r.published, r.delivered, cfg.duration, r.elapsed)
			if r.pubErrors > 0 {
				v = fmt.Sprintf("publisher-errors (%d)", r.pubErrors) // the numbers do not describe the offered load
			}
			fmt.Printf("| %s | %d | %.0f | %.0f | %d | %s | %s | %s |\n", name, rate,
				float64(r.published)/cfg.duration.Seconds(), float64(r.delivered)/r.elapsed.Seconds(),
				r.published-r.delivered, round(r.p50), round(r.p99), v)
			fmt.Fprintf(os.Stderr, "done %s @ %d/s\n", name, rate)
		}
	}
	return 0
}

func round(d time.Duration) time.Duration {
	switch {
	case d >= time.Second:
		return d.Round(10 * time.Millisecond)
	case d >= time.Millisecond:
		return d.Round(100 * time.Microsecond)
	}
	return d.Round(time.Microsecond)
}

func strategyFor(cfg config, name string) (relevo.Strategy, error) {
	var n int
	switch {
	case name == "poll":
		return relevo.Poll(cfg.interval), nil
	case scan(name, "workers%d", &n) && n > 0:
		return relevo.PollWorkers(n, cfg.interval), nil
	case scan(name, "listen%d", &n) && n > 0:
		return relevo.ListenNotify(n, cfg.fallback), nil
	}
	return relevo.Strategy{}, fmt.Errorf("unknown strategy %q (want poll, workersN or listenN)", name)
}

func scan(name, format string, n *int) bool {
	var rest string
	got, _ := fmt.Sscanf(name, format+"%s", n, &rest)
	if got == 2 {
		return false // trailing junk
	}
	got, _ = fmt.Sscanf(name, format, n)
	return got == 1 && fmt.Sprintf(format, *n) == name
}

// measuring is the Deliverer under test: it records latency and counts deliveries.
type measuring struct {
	inner relevo.Deliverer // nil: sleep for work instead
	work  time.Duration
	n     atomic.Int64
	last  atomic.Int64 // UnixNano of the latest delivery
	mu    sync.Mutex
	lat   []time.Duration
}

func (m *measuring) Deliver(ctx context.Context, d relevo.Delivery) error {
	if m.inner != nil {
		if err := m.inner.Deliver(ctx, d); err != nil {
			return err
		}
	} else if m.work > 0 {
		time.Sleep(m.work)
	}
	var p struct {
		T int64 `json:"t"`
	}
	if err := json.Unmarshal(d.Payload, &p); err == nil {
		l := time.Since(time.Unix(0, p.T))
		m.mu.Lock()
		m.lat = append(m.lat, l)
		m.mu.Unlock()
	}
	m.last.Store(time.Now().UnixNano())
	m.n.Add(1)
	return nil
}

type result struct {
	published, delivered int           // delivered: everything delivered by the end of the drain
	pubErrors            int           // publisher goroutines that stopped on a database error
	elapsed              time.Duration // from the first publish to the last delivery (at least the window)
	p50, p99             time.Duration
}

func runStep(parent context.Context, cfg config, pool *pgxpool.Pool, inner relevo.Deliverer, strat relevo.Strategy, rate int) (result, error) {
	// A stalled database must not hang the benchmark: bound the whole step.
	ctx, cancelStep := context.WithTimeout(parent, cfg.duration+cfg.drain+2*time.Minute)
	defer cancelStep()
	if _, err := pool.Exec(ctx, `TRUNCATE relevo_outbox`); err != nil {
		return result{}, fmt.Errorf("truncate: %w", err)
	}
	m := &measuring{inner: inner, work: cfg.work}
	relay, err := relevo.NewRelay(pool, m,
		relevo.WithStrategy(strat), relevo.WithBatchSize(cfg.batch), relevo.WithLease(2*time.Hour),
		relevo.WithLogger(slog.New(slog.NewTextHandler(io.Discard, nil))))
	if err != nil {
		return result{}, fmt.Errorf("relay: %w", err)
	}
	relay.Start(ctx)

	var published, pubErrors atomic.Int64
	start := time.Now()
	deadline := start.Add(cfg.duration)
	var wg sync.WaitGroup
	perPub := float64(rate) / float64(cfg.publishers)
	for p := 0; p < cfg.publishers; p++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			sent := 0
			tick := time.NewTicker(10 * time.Millisecond)
			defer tick.Stop()
			for now := range tick.C {
				if now.After(deadline) {
					return
				}
				// Open loop: how many events should exist by now, not "one batch per tick", so a
				// slow commit shows up as a lower offered rate instead of hiding it.
				n := int(perPub*now.Sub(start).Seconds()) - sent
				if n <= 0 {
					continue
				}
				tx, err := pool.Begin(ctx)
				if err != nil {
					pubErrors.Add(1)
					return
				}
				for i := 0; i < n; i++ {
					payload := []byte(fmt.Sprintf(`{"t":%d}`, time.Now().UnixNano()))
					if _, err := relevo.Publish(ctx, tx, relevo.Event{Topic: "bench", Payload: payload}); err != nil {
						_ = tx.Rollback(ctx)
						pubErrors.Add(1)
						return
					}
				}
				if err := tx.Commit(ctx); err != nil {
					pubErrors.Add(1)
					return
				}
				sent += n
				published.Add(int64(n))
			}
		}()
	}
	wg.Wait()
	pub := int(published.Load())

	drainUntil := time.Now().Add(cfg.drain)
	for int(m.n.Load()) < pub && time.Now().Before(drainUntil) {
		time.Sleep(50 * time.Millisecond)
	}
	sctx, cancel := context.WithTimeout(ctx, 60*time.Second)
	defer cancel()
	if err := relay.Stop(sctx); err != nil {
		// Workers still running would contaminate the next step: stop the whole run.
		return result{}, fmt.Errorf("stopping the relay: %w", err)
	}

	m.mu.Lock()
	lat := append([]time.Duration(nil), m.lat...)
	m.mu.Unlock()
	elapsed := time.Unix(0, m.last.Load()).Sub(start)
	if elapsed < cfg.duration {
		elapsed = cfg.duration
	}
	return result{published: pub, delivered: int(m.n.Load()), elapsed: elapsed, pubErrors: int(pubErrors.Load()),
		p50: percentile(lat, 50), p99: percentile(lat, 99)}, nil
}

func openPostgres(ctx context.Context, dsn string) (*pgxpool.Pool, string, func(), error) {
	cleanup := func() {}
	if dsn == "" {
		ctr, err := tcpostgres.Run(ctx, "postgres:16-alpine",
			tcpostgres.WithDatabase("bench"), tcpostgres.WithUsername("bench"), tcpostgres.WithPassword("bench"),
			testcontainers.WithWaitStrategy(wait.ForLog("database system is ready to accept connections").
				WithOccurrence(2).WithStartupTimeout(90*time.Second)))
		if err != nil {
			return nil, "", nil, err
		}
		cleanup = func() { _ = ctr.Terminate(context.Background()) }
		if dsn, err = ctr.ConnectionString(ctx, "sslmode=disable", "pool_max_conns=60"); err != nil {
			cleanup()
			return nil, "", nil, err
		}
	}
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		cleanup()
		return nil, "", nil, err
	}
	var version string
	if err := pool.QueryRow(ctx, `SELECT version()`).Scan(&version); err != nil {
		pool.Close()
		cleanup()
		return nil, "", nil, err
	}
	return pool, version, cleanup, nil
}

func openNATS(ctx context.Context) (relevo.Deliverer, func(), func(), error) {
	ctr, err := tcnats.Run(ctx, "nats:2.10-alpine")
	if err != nil {
		return nil, nil, nil, err
	}
	cleanup := func() { _ = ctr.Terminate(context.Background()) }
	url, err := ctr.ConnectionString(ctx)
	if err != nil {
		cleanup()
		return nil, nil, nil, err
	}
	nc, err := nats.Connect(url)
	if err != nil {
		cleanup()
		return nil, nil, nil, err
	}
	js, err := jetstream.New(nc)
	if err != nil {
		cleanup()
		return nil, nil, nil, err
	}
	st, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "BENCH", Subjects: []string{"bench.>"}, Duplicates: time.Minute})
	if err != nil {
		cleanup()
		return nil, nil, nil, err
	}
	purge := func() { _ = st.Purge(context.Background()) }
	return natsdeliver.New(js, natsdeliver.WithSubject(func(string) string { return "bench.e" })), purge,
		func() { nc.Close(); cleanup() }, nil
}

func printEnvironment(cfg config, pgVersion string) {
	fmt.Println("<!-- generated by relevo-bench -->")
	fmt.Printf("- go: %s %s/%s, GOMAXPROCS=%d\n", runtime.Version(), runtime.GOOS, runtime.GOARCH, runtime.GOMAXPROCS(0))
	fmt.Printf("- cpu: %s\n- memory: %s\n", cpuModel(), memTotal())
	fmt.Printf("- postgres: %s\n", strings.Join(strings.Fields(pgVersion)[:2], " "))
	fmt.Printf("- deliverer: %s", cfg.deliverer)
	if cfg.deliverer == "noop" {
		fmt.Printf(" (sleeps %s per event)", cfg.work)
	}
	fmt.Printf("\n- batch: %d, publishers: %d, step: %s + %s drain, poll interval %s, listen fallback %s\n\n",
		cfg.batch, cfg.publishers, cfg.duration, cfg.drain, cfg.interval, cfg.fallback)
}

func cpuModel() string { return procField("/proc/cpuinfo", "model name") }
func memTotal() string { return procField("/proc/meminfo", "MemTotal") }

func procField(path, key string) string {
	f, err := os.Open(path)
	if err != nil {
		return "unknown"
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		if k, v, ok := strings.Cut(sc.Text(), ":"); ok && strings.TrimSpace(k) == key {
			return strings.TrimSpace(v)
		}
	}
	return "unknown"
}
