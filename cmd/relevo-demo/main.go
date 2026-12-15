// Command relevo-demo runs four failure scenarios against a real Postgres and prints what Relevo
// decides in each. Every line is read back from the database, and a scenario whose guarantee does
// not hold ends the program with an error, so the output below is evidence and not narration.
//
// The third scenario kills a real child process with SIGKILL while it is delivering. The
// destination of the first scenario is an in-process stand-in and the database fault of the second
// is a trigger: those two are simulated, the waits, the claims and the kill are not.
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
	"os/exec"
	"sort"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/testcontainers/testcontainers-go"
	tcpostgres "github.com/testcontainers/testcontainers-go/modules/postgres"
	"github.com/testcontainers/testcontainers-go/wait"

	"github.com/Ranta2025/relevo"
)

const lease = 6 * time.Second // the smallest lease NewRelay accepts for batch 1 and a 1 s delivery timeout

var quiet = slog.New(slog.NewTextHandler(io.Discard, nil))

func main() { os.Exit(run()) }

func run() int {
	dsn := flag.String("dsn", "", "Postgres DSN; empty starts a postgres:16-alpine container")
	child := flag.Bool("child", false, "internal: run the relay that gets killed in scenario 3")
	flag.Parse()
	ctx := context.Background()

	if *child {
		return runChild(ctx, *dsn)
	}

	cleanup := func() {}
	if *dsn == "" {
		ctr, err := tcpostgres.Run(ctx, "postgres:16-alpine",
			tcpostgres.WithDatabase("demo"), tcpostgres.WithUsername("demo"), tcpostgres.WithPassword("demo"),
			testcontainers.WithWaitStrategy(wait.ForLog("database system is ready to accept connections").
				WithOccurrence(2).WithStartupTimeout(90*time.Second)))
		if err != nil {
			fmt.Fprintln(os.Stderr, "postgres:", err)
			return 1
		}
		cleanup = func() { _ = ctr.Terminate(context.Background()) }
		if *dsn, err = ctr.ConnectionString(ctx, "sslmode=disable", "pool_max_conns=20"); err != nil {
			fmt.Fprintln(os.Stderr, err)
			cleanup()
			return 1
		}
	}
	defer cleanup()

	pool, err := pgxpool.New(ctx, *dsn)
	if err != nil {
		fmt.Fprintln(os.Stderr, "pool:", err)
		return 1
	}
	defer pool.Close()
	d := &demo{ctx: ctx, pool: pool, dsn: *dsn}
	if err := d.setup(); err != nil {
		fmt.Fprintln(os.Stderr, "setup:", err)
		return 1
	}

	fmt.Println("Relevo demo: four failures, a real Postgres, and what the library decides.")
	fmt.Println()
	fmt.Printf("setup     database    Postgres %s, outbox tables migrated\n", d.pgVersion())
	fmt.Printf("setup     relay       lease %s, delivery timeout 1s, retry backoff 1s (event ids vary per run)\n", lease)
	for i, sc := range []func() error{d.linkCut, d.lostConfirmation, d.killedProcess, d.fourWorkers} {
		fmt.Println()
		if err := sc(); err != nil {
			fmt.Printf("\nFAILED scenario %d: %v\n", i+1, err)
			return 1
		}
	}
	fmt.Println()
	fmt.Println("all four guarantees held")
	return 0
}

type demo struct {
	ctx  context.Context
	pool *pgxpool.Pool
	dsn  string
}

func (d *demo) setup() error {
	if err := relevo.Migrate(d.ctx, d.pool); err != nil {
		return err
	}
	_, err := d.pool.Exec(d.ctx, `CREATE TABLE IF NOT EXISTS demo_effect (n serial PRIMARY KEY, event_id text NOT NULL)`)
	return err
}

func (d *demo) pgVersion() string {
	var v string
	_ = d.pool.QueryRow(d.ctx, `SELECT version()`).Scan(&v)
	f := strings.Fields(v)
	if len(f) >= 2 {
		return f[1]
	}
	return v
}

func (d *demo) reset() error {
	_, err := d.pool.Exec(d.ctx, `TRUNCATE relevo_outbox, relevo_processed, demo_effect`)
	return err
}

func say(who, what, detail string) { fmt.Printf("%-9s %-11s %s\n", who, what, detail) }

func (d *demo) publish(n int) ([]string, error) {
	tx, err := d.pool.Begin(d.ctx)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback(d.ctx) }()
	var ids []string
	for i := 0; i < n; i++ {
		id, err := relevo.Publish(d.ctx, tx, relevo.Event{Topic: "order.created",
			Payload: json.RawMessage(fmt.Sprintf(`{"order":%d}`, i+1))})
		if err != nil {
			return nil, err
		}
		ids = append(ids, id)
	}
	return ids, tx.Commit(d.ctx)
}

type row struct {
	Status   string
	Attempts int
	Leased   float64 // seconds until next_attempt_at
}

func (d *demo) row(id string) (row, error) {
	var r row
	err := d.pool.QueryRow(d.ctx,
		`SELECT status, attempts, extract(epoch FROM next_attempt_at - now()) FROM relevo_outbox WHERE id = $1`, id).
		Scan(&r.Status, &r.Attempts, &r.Leased)
	return r, err
}

func (d *demo) countStatus(status string) (n int, err error) {
	err = d.pool.QueryRow(d.ctx, `SELECT count(*) FROM relevo_outbox WHERE status = $1`, status).Scan(&n)
	return
}

func (d *demo) relay(dl relevo.Deliverer, opts ...relevo.Option) (*relevo.Relay, error) {
	base := []relevo.Option{
		relevo.WithLogger(quiet), relevo.WithBatchSize(1), relevo.WithLease(lease),
		relevo.WithDeliverTimeout(time.Second), relevo.WithConfirmDelays(),
		relevo.WithRetry(time.Second, time.Minute, 3), relevo.WithUnavailableWait(time.Second),
	}
	return relevo.NewRelay(d.pool, dl, append(base, opts...)...)
}

func short(id string) string { return id[:8] }

// ---------------------------------------------------------------- scenario 1: the link is cut

type link struct {
	mu   sync.Mutex
	up   bool
	seen map[string]int
}

func (l *link) Deliver(_ context.Context, dl relevo.Delivery) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if !l.up {
		return fmt.Errorf("connection refused: %w", relevo.ErrUnavailable)
	}
	l.seen[dl.ID]++
	return nil
}

func (d *demo) linkCut() error {
	fmt.Println("[1] the destination goes away: events wait, nothing is lost, no attempt is spent")
	fmt.Println()
	if err := d.reset(); err != nil {
		return err
	}
	l := &link{seen: map[string]int{}}
	r, err := d.relay(l, relevo.WithBatchSize(3), relevo.WithLease(3*lease)) // 3 events x 6 s
	if err != nil {
		return err
	}
	ids, err := d.publish(3)
	if err != nil {
		return err
	}
	say("app", "publish", "3 orders, committed with their data")
	say("link", "cut", "every delivery is refused (ErrUnavailable)")
	sent, err := r.RunOnce(d.ctx)
	if err != nil {
		return err
	}
	for _, id := range ids {
		rw, err := d.row(id)
		if err != nil {
			return err
		}
		say("relay", "tried", fmt.Sprintf("%s  %s  attempts=%d", short(id), rw.Status, rw.Attempts))
		if rw.Status != "PENDING" || rw.Attempts != 0 {
			return fmt.Errorf("event %s: %s attempts=%d, want PENDING attempts=0", short(id), rw.Status, rw.Attempts)
		}
	}
	say("relay", "result", fmt.Sprintf("%d delivered; an outage does not use up the retry budget", sent))
	l.mu.Lock()
	l.up = true
	l.mu.Unlock()
	say("link", "restored", "waiting for the 1s wait after \"unavailable\" to pass")
	time.Sleep(1200 * time.Millisecond)
	if _, err := r.RunOnce(d.ctx); err != nil {
		return err
	}
	n, err := d.countStatus("SENT")
	if err != nil {
		return err
	}
	say("relay", "retry", fmt.Sprintf("%d of 3 events SENT", n))
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, id := range ids {
		if l.seen[id] != 1 {
			return fmt.Errorf("event %s delivered %d times, want 1", short(id), l.seen[id])
		}
	}
	say("check", "ok", "each event reached the destination exactly once")
	return nil
}

// ------------------------------------------------- scenario 2: delivered, but the confirmation is lost

const blockSent = `
CREATE OR REPLACE FUNCTION demo_block_sent() RETURNS trigger AS $$
BEGIN RAISE EXCEPTION 'simulated database failure'; END $$ LANGUAGE plpgsql;
CREATE TRIGGER demo_block BEFORE UPDATE ON relevo_outbox
  FOR EACH ROW WHEN (NEW.status = 'SENT') EXECUTE FUNCTION demo_block_sent();`

func (d *demo) lostConfirmation() error {
	fmt.Println("[2] delivered, but the database fails when recording it: redelivery, one effect")
	fmt.Println()
	if err := d.reset(); err != nil {
		return err
	}
	var mu sync.Mutex
	deliveries := 0
	receiver := deliverFunc(func(ctx context.Context, dl relevo.Delivery) error {
		mu.Lock()
		deliveries++
		n := deliveries
		mu.Unlock()
		tx, err := d.pool.Begin(ctx)
		if err != nil {
			return err
		}
		defer func() { _ = tx.Rollback(ctx) }()
		first, err := relevo.ProcessOnce(ctx, tx, "mailer", dl.ID)
		if err != nil {
			return err
		}
		if first {
			if _, err := tx.Exec(ctx, `INSERT INTO demo_effect (event_id) VALUES ($1)`, dl.ID); err != nil {
				return err
			}
			say("receiver", fmt.Sprintf("delivery %d", n), "first time: effect applied (email sent)")
		} else {
			say("receiver", fmt.Sprintf("delivery %d", n), "ProcessOnce: already handled, effect skipped")
		}
		return tx.Commit(ctx)
	})
	r, err := d.relay(receiver)
	if err != nil {
		return err
	}
	ids, err := d.publish(1)
	if err != nil {
		return err
	}
	id := ids[0]
	if _, err := d.pool.Exec(d.ctx, blockSent); err != nil {
		return err
	}
	defer func() { _, _ = d.pool.Exec(d.ctx, `DROP TRIGGER IF EXISTS demo_block ON relevo_outbox`) }()
	say("db", "fault", "writes that mark an event SENT now fail")
	if _, err := r.RunOnce(d.ctx); err != nil {
		return err
	}
	rw, err := d.row(id)
	if err != nil {
		return err
	}
	say("relay", "recorded?", fmt.Sprintf("no: %s attempts=%d, held by its lease (%.0fs left), not marked DEAD", rw.Status, rw.Attempts, rw.Leased))
	if rw.Status != "PENDING" || rw.Attempts != 1 {
		return fmt.Errorf("state %s attempts=%d, want PENDING attempts=1", rw.Status, rw.Attempts)
	}
	if _, err := d.pool.Exec(d.ctx, `DROP TRIGGER demo_block ON relevo_outbox`); err != nil {
		return err
	}
	say("db", "recovered", fmt.Sprintf("waiting %s for the lease to expire (a real wait)", lease))
	if err := d.waitDelivered(r, 1); err != nil {
		return err
	}
	rw, err = d.row(id)
	if err != nil {
		return err
	}
	var effects int
	if err := d.pool.QueryRow(d.ctx, `SELECT count(*) FROM demo_effect`).Scan(&effects); err != nil {
		return err
	}
	mu.Lock()
	defer mu.Unlock()
	say("result", "summary", fmt.Sprintf("%d deliveries, %d effect, event %s", deliveries, effects, rw.Status))
	if deliveries != 2 || effects != 1 || rw.Status != "SENT" {
		return fmt.Errorf("deliveries=%d effects=%d state=%s, want 2, 1, SENT", deliveries, effects, rw.Status)
	}
	say("check", "ok", "at-least-once delivery, exactly-once effect")
	return nil
}

// waitDelivered keeps running the relay until it delivers want events, within 20 s.
func (d *demo) waitDelivered(r *relevo.Relay, want int) error {
	got := 0
	deadline := time.Now().Add(20 * time.Second)
	for got < want {
		if time.Now().After(deadline) {
			return fmt.Errorf("only %d of %d delivered after 20s", got, want)
		}
		n, err := r.RunOnce(d.ctx)
		if err != nil {
			return err
		}
		got += n
		if n == 0 {
			time.Sleep(300 * time.Millisecond)
		}
	}
	return nil
}

type deliverFunc func(ctx context.Context, dl relevo.Delivery) error

func (f deliverFunc) Deliver(ctx context.Context, dl relevo.Delivery) error { return f(ctx, dl) }

// ------------------------------------------------------ scenario 3: a worker process is killed

func runChild(ctx context.Context, dsn string) int {
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		return 1
	}
	stuck := deliverFunc(func(_ context.Context, dl relevo.Delivery) error {
		fmt.Printf("CHILD delivering %s\n", dl.ID)
		select {} // never returns: the parent kills this process mid-delivery
	})
	r, err := relevo.NewRelay(pool, stuck, relevo.WithLogger(quiet), relevo.WithBatchSize(1),
		relevo.WithLease(lease), relevo.WithDeliverTimeout(time.Second), relevo.WithConfirmDelays(),
		relevo.WithStrategy(relevo.Poll(100*time.Millisecond)))
	if err != nil {
		return 1
	}
	r.Start(ctx)
	select {}
}

func (d *demo) killedProcess() error {
	fmt.Println("[3] a worker process is killed (SIGKILL) while delivering: the lease returns the event")
	fmt.Println()
	if err := d.reset(); err != nil {
		return err
	}
	ids, err := d.publish(1)
	if err != nil {
		return err
	}
	id := ids[0]
	say("app", "publish", "1 order")

	cmd := exec.Command(os.Args[0], "-child", "-dsn", d.dsn)
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return err
	}
	if err := cmd.Start(); err != nil {
		return err
	}
	say("worker", "started", fmt.Sprintf("separate process, pid %d", cmd.Process.Pid))
	line := make(chan string, 1)
	go func() {
		sc := bufio.NewScanner(stdout)
		for sc.Scan() {
			if strings.HasPrefix(sc.Text(), "CHILD delivering") {
				line <- sc.Text()
				return
			}
		}
		line <- ""
	}()
	select {
	case l := <-line:
		if l == "" {
			return fmt.Errorf("the worker exited before delivering")
		}
		say("worker", "delivering", "claimed the event and is inside Deliver")
	case <-time.After(30 * time.Second):
		_ = cmd.Process.Kill()
		return fmt.Errorf("the worker never started delivering")
	}
	if err := cmd.Process.Signal(syscall.SIGKILL); err != nil {
		return err
	}
	_ = cmd.Wait()
	say("worker", "killed", "SIGKILL, no chance to record anything")
	rw, err := d.row(id)
	if err != nil {
		return err
	}
	say("db", "event", fmt.Sprintf("%s attempts=%d, leased for %.0fs more: nobody else may take it yet", rw.Status, rw.Attempts, rw.Leased))
	if rw.Status != "PENDING" || rw.Attempts != 1 {
		return fmt.Errorf("state %s attempts=%d, want PENDING attempts=1", rw.Status, rw.Attempts)
	}

	var deliveries int
	r, err := d.relay(deliverFunc(func(context.Context, relevo.Delivery) error { deliveries++; return nil }))
	if err != nil {
		return err
	}
	n, err := r.RunOnce(d.ctx)
	if err != nil {
		return err
	}
	say("relay B", "right away", fmt.Sprintf("%d claimed: the lease still holds", n))
	if n != 0 {
		return fmt.Errorf("a leased event was claimed %d times", n)
	}
	start := time.Now()
	if err := d.waitDelivered(r, 1); err != nil {
		return err
	}
	rw, err = d.row(id)
	if err != nil {
		return err
	}
	say("relay B", "after lease", fmt.Sprintf("delivered after %.0fs: %s attempts=%d", time.Since(start).Seconds(), rw.Status, rw.Attempts))
	if rw.Status != "SENT" || rw.Attempts != 2 || deliveries != 1 {
		return fmt.Errorf("state %s attempts=%d deliveries=%d, want SENT 2 1", rw.Status, rw.Attempts, deliveries)
	}
	say("check", "ok", "the event survived the death of its worker")
	return nil
}

// ------------------------------------------------- scenario 4: four workers, no double delivery

func (d *demo) fourWorkers() error {
	fmt.Println("[4] four workers share one table: every event goes out once")
	fmt.Println()
	if err := d.reset(); err != nil {
		return err
	}
	const total = 200
	if _, err := d.publish(total); err != nil {
		return err
	}
	say("app", "publish", fmt.Sprintf("%d orders in one transaction", total))
	var mu sync.Mutex
	seen := map[string]int{}
	r, err := relevo.NewRelay(d.pool, deliverFunc(func(_ context.Context, dl relevo.Delivery) error {
		time.Sleep(2 * time.Millisecond)
		mu.Lock()
		seen[dl.ID]++
		mu.Unlock()
		return nil
	}), relevo.WithLogger(quiet), relevo.WithBatchSize(5),
		relevo.WithStrategy(relevo.PollWorkers(4, 50*time.Millisecond)))
	if err != nil {
		return err
	}
	r.Start(d.ctx)
	deadline := time.Now().Add(30 * time.Second)
	for {
		n, err := d.countStatus("SENT")
		if err != nil {
			return err
		}
		if n == total {
			break
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("only %d of %d SENT after 30s", n, total)
		}
		time.Sleep(50 * time.Millisecond)
	}
	stopCtx, cancel := context.WithTimeout(d.ctx, 10*time.Second)
	defer cancel()
	if err := r.Stop(stopCtx); err != nil {
		return err
	}
	mu.Lock()
	defer mu.Unlock()
	counts := make([]int, 0, len(seen))
	for _, c := range seen {
		counts = append(counts, c)
	}
	sort.Ints(counts)
	say("relay", "4 workers", fmt.Sprintf("%d distinct events delivered, most deliveries of one event: %d", len(seen), counts[len(counts)-1]))
	if len(seen) != total || counts[len(counts)-1] != 1 {
		return fmt.Errorf("%d distinct, max %d deliveries; want %d and 1", len(seen), counts[len(counts)-1], total)
	}
	say("check", "ok", "SKIP LOCKED: no event taken twice")
	return nil
}
