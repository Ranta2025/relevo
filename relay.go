package relevo

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"math/rand/v2"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// Delivery is what a Deliverer receives. ID is stable across retries: use it as the receiver's
// idempotency key.
type Delivery struct {
	ID      string
	Topic   string
	Payload []byte
	Attempt int
}

// Deliverer sends one event to its destination. Wrap ErrUnavailable or ErrPermanent to steer the
// retry policy; any other error is treated as transient.
type Deliverer interface {
	Deliver(ctx context.Context, d Delivery) error
}

var (
	// ErrUnavailable: the destination cannot be reached right now. The attempt is refunded, so an
	// outage does not burn the retry budget.
	ErrUnavailable = errors.New("relevo: destination unavailable")
	// ErrPermanent: retrying cannot help. The event goes straight to DEAD.
	ErrPermanent = errors.New("relevo: permanent delivery failure")
)

// maxAttemptsExceeded is the last_error of an event whose attempts were spent without the result
// ever being recorded (the original project audit rule: never deliver it again).
const maxAttemptsExceeded = "max_attempts_exceeded"

// notifyChannel is the Postgres channel Publish notifies and ListenNotify listens on. It is
// concatenated into a LISTEN statement: keep it a compile-time constant, never caller input.
const notifyChannel = "relevo_outbox"

const (
	listenRetryMin = 500 * time.Millisecond // first wait before reconnecting the listener
	listenRetryMax = 30 * time.Second       // the wait stops growing here
)

// listenDelay is the wait before reconnect attempt n (0 is the first after a good connection):
// the minimum doubled n times, capped.
func listenDelay(n int) time.Duration {
	d := listenRetryMin
	for i := 0; i < n && d < listenRetryMax; i++ {
		d *= 2
	}
	if d > listenRetryMax {
		d = listenRetryMax
	}
	return d
}

// reconnectWait is the wait before reconnect attempt n with jitter factor r in [0, 1). The cap is
// applied after the jitter, so the documented maximum holds.
func reconnectWait(n int, r float64) time.Duration {
	if w := jittered(listenDelay(n), r); w < listenRetryMax {
		return w
	}
	return listenRetryMax
}

// jittered scales d by a factor in [0.8, 1.2) chosen by r in [0, 1), so relays that lost their
// listener at the same moment do not reconnect in lockstep.
func jittered(d time.Duration, r float64) time.Duration {
	return time.Duration(math.Round(float64(d) * (0.8 + 0.4*r)))
}

// Strategy decides how the relay finds work.
type Strategy struct {
	interval time.Duration
	workers  int
	listen   bool
}

// Poll claims due events every interval (the behaviour the original project runs today).
func Poll(interval time.Duration) Strategy { return PollWorkers(1, interval) }

// ListenNotify is PollWorkers plus a wake-up: Publish sends a Postgres NOTIFY on commit and a
// dedicated connection (LISTEN) wakes the workers at once, so delivery does not wait for a poll
// tick. fallback is the polling interval that still runs underneath: it catches lost
// notifications, the events a backoff or lease makes due later, and everything while the listening
// connection is down (it reconnects by itself and then wakes the workers). The listener holds one
// connection outside the pool for the relay's lifetime.
func ListenNotify(n int, fallback time.Duration) Strategy {
	return Strategy{interval: fallback, workers: n, listen: true}
}

// PollWorkers runs n independent claim loops over the same table. They never take the same row
// (FOR UPDATE SKIP LOCKED) and each works through its own batch, so the lease rule holds per
// worker. Ordering across workers is not guaranteed. Keep n below the pool size.
func PollWorkers(n int, interval time.Duration) Strategy {
	return Strategy{interval: interval, workers: n}
}

// Option configures a Relay.
type Option func(*Relay)

// WithStrategy selects how the relay finds work. Default: Poll(5s).
func WithStrategy(s Strategy) Option { return func(r *Relay) { r.strategy = s } }

// WithRetry sets the backoff base, its cap and the attempts before DEAD.
// Defaults (the original project): 30s, 30m, 8.
func WithRetry(base, max time.Duration, attempts int) Option {
	return func(r *Relay) { r.retryBase, r.retryMax, r.maxAttempts = base, max, attempts }
}

// WithUnavailableWait sets the fixed wait after ErrUnavailable. Default 30s.
func WithUnavailableWait(d time.Duration) Option { return func(r *Relay) { r.unavailableWait = d } }

// WithConfirmDelays sets the waits between retries of the "mark as SENT" write.
// Default 100ms, 300ms, 900ms.
func WithConfirmDelays(d ...time.Duration) Option { return func(r *Relay) { r.confirmDelays = d } }

// WithRedactor cleans error text once, before it reaches last_error or the log.
func WithRedactor(f func(string) string) Option { return func(r *Relay) { r.redact = f } }

// WithBatchSize sets how many events one run claims. Default 10.
func WithBatchSize(n int) Option { return func(r *Relay) { r.batchSize = n } }

// WithDeliverTimeout bounds one Deliver call. Default 30s.
func WithDeliverTimeout(d time.Duration) Option { return func(r *Relay) { r.deliverTimeout = d } }

// WithLease sets how long a claimed event is held for its worker. Default 10m.
func WithLease(d time.Duration) Option { return func(r *Relay) { r.lease = d } }

// WithLogger sets the logger. Default slog.Default().
func WithLogger(l *slog.Logger) Option { return func(r *Relay) { r.log = l } }

// Relay moves events from the outbox to a Deliverer.
type Relay struct {
	pool      *pgxpool.Pool
	deliverer Deliverer
	log       *slog.Logger
	redact    func(string) string
	observer  Observer

	strategy        Strategy
	retryBase       time.Duration
	retryMax        time.Duration
	maxAttempts     int
	unavailableWait time.Duration
	confirmDelays   []time.Duration
	batchSize       int
	deliverTimeout  time.Duration
	lease           time.Duration

	mu     sync.Mutex
	stop   chan struct{}
	done   chan struct{}
	serial sync.Mutex // held by RunOnce when the strategy has a single worker
	runMu  sync.Mutex // one RunOnce at a time per relay
}

// NewRelay validates the configuration. The lease must cover the worst case of one run (every
// claimed event waiting its turn behind slower ones), otherwise rows would be claimed again while
// still queued and delivered twice (the original project audit 4, S3).
func NewRelay(pool *pgxpool.Pool, d Deliverer, opts ...Option) (*Relay, error) {
	if pool == nil {
		return nil, errors.New("relevo: pool is required")
	}
	if d == nil {
		return nil, errors.New("relevo: deliverer is required")
	}
	r := &Relay{
		pool: pool, deliverer: d, log: slog.Default(), redact: func(s string) string { return s },
		strategy:        Poll(5 * time.Second),
		retryBase:       30 * time.Second,
		retryMax:        30 * time.Minute,
		maxAttempts:     8,
		unavailableWait: 30 * time.Second,
		confirmDelays:   []time.Duration{100 * time.Millisecond, 300 * time.Millisecond, 900 * time.Millisecond},
		batchSize:       10,
		deliverTimeout:  30 * time.Second,
		lease:           10 * time.Minute,
	}
	for _, o := range opts {
		o(r)
	}

	switch {
	case r.batchSize < 1:
		return nil, errors.New("relevo: batch size must be at least 1")
	case r.maxAttempts < 1:
		return nil, errors.New("relevo: max attempts must be at least 1")
	case r.deliverTimeout <= 0 || r.lease <= 0 || r.retryBase <= 0 || r.retryMax < r.retryBase:
		return nil, errors.New("relevo: durations must be positive and retry max >= base")
	case r.strategy.interval <= 0:
		return nil, errors.New("relevo: poll interval must be positive")
	case r.strategy.workers < 1:
		return nil, errors.New("relevo: workers must be at least 1")
	case time.Duration(r.batchSize)*r.perEventBudget() > r.lease:
		return nil, fmt.Errorf("relevo: lease %s is shorter than batch %d x per-event budget %s (delivery timeout %s plus outcome writes): events would be claimed again while still queued",
			r.lease, r.batchSize, r.perEventBudget(), r.deliverTimeout)
	}
	return r, nil
}

type claimed struct {
	id       string
	topic    string
	payload  []byte
	attempts int
	claim    int           // fencing token: monotonic, never refunded, bumped by every claim
	took     time.Duration // time spent in the Deliverer, for the observer
}

// RunOnce claims the due events (safe to call from several goroutines: claims never overlap) and delivers them one after another. It returns how many were
// delivered and recorded as SENT.
func (r *Relay) RunOnce(ctx context.Context) (int, error) {
	sent, _, err := r.run(ctx)
	return sent, err
}

// run is RunOnce that also reports how many events it claimed, so a loop can tell a full batch
// (more work probably waits) from a short one.
func (r *Relay) run(ctx context.Context) (sent, claimedN int, err error) {
	if r.strategy.workers == 1 {
		r.serial.Lock()
		defer r.serial.Unlock()
	}
	rows, err := r.claim(ctx)
	if err != nil {
		// A cancellation (Stop) is not a failure; a caller deadline that expired while waiting is.
		if !errors.Is(ctx.Err(), context.Canceled) {
			r.observe(Observation{Kind: KindClaimFailed})
		}
		return 0, 0, err
	}
	if len(rows) > 0 {
		r.observe(Observation{Kind: KindClaimed, Count: len(rows)})
	}
	for _, c := range rows {
		if r.process(ctx, c) {
			sent++
		}
	}
	return sent, len(rows), nil
}

// claim takes due events and counts the attempt in ONE statement, so two workers cannot take the
// same row. The returned claims value is the fencing token of this claim: attempts can be
// refunded (ErrUnavailable), claims never goes back, so a late write of an older claim cannot match.
func (r *Relay) claim(ctx context.Context) ([]claimed, error) {
	// ctx bounds only the wait for a connection (a worker blocked on a saturated pool must be
	// freed by Stop). Once the connection is ours the statement runs detached from ctx, with its own
	// deadline: abandoning an UPDATE the server may already have applied would leave events claimed
	// by nobody until their lease expires.
	conn, err := r.pool.Acquire(ctx)
	if err != nil {
		return nil, fmt.Errorf("relevo: claim: %w", err)
	}
	defer conn.Release()
	qctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), claimTimeout)
	defer cancel()

	res, err := conn.Query(qctx,
		`UPDATE relevo_outbox AS m
		    SET attempts = m.attempts + 1,
		        claims = m.claims + 1,
		        next_attempt_at = now() + make_interval(secs => $2),
		        updated_at = now()
		  WHERE m.id IN (
		    SELECT id FROM relevo_outbox
		     WHERE status = 'PENDING' AND next_attempt_at <= now()
		     ORDER BY next_attempt_at
		     LIMIT $1
		     FOR UPDATE SKIP LOCKED)
		RETURNING m.id, m.topic, m.payload, m.attempts, m.claims`,
		r.batchSize, r.lease.Seconds())
	if err != nil {
		return nil, fmt.Errorf("relevo: claim: %w", err)
	}
	defer res.Close()

	var out []claimed
	for res.Next() {
		var c claimed
		if err := res.Scan(&c.id, &c.topic, &c.payload, &c.attempts, &c.claim); err != nil {
			return nil, fmt.Errorf("relevo: claim scan: %w", err)
		}
		out = append(out, c)
	}
	return out, res.Err()
}

// process delivers one claimed event and records the outcome. It reports whether the event ended
// as SENT.
func (r *Relay) process(ctx context.Context, c claimed) bool {
	// Hard cap, checked before delivering: the attempts are spent and the result was never
	// recorded. Delivering again would loop forever on a persistent write failure.
	if c.attempts > r.maxAttempts {
		r.markDead(c, maxAttemptsExceeded, ReasonMaxAttemptsExceeded)
		return false
	}

	// Outcome writes must survive a cancelled run context (shutdown), so they use their own.
	start := time.Now()
	err := r.deliver(ctx, c)
	c.took = time.Since(start)
	if err == nil {
		return r.markSent(c)
	}

	switch {
	case errors.Is(err, ErrUnavailable):
		r.markUnavailable(c)
	case errors.Is(err, ErrPermanent), c.attempts >= r.maxAttempts:
		reason := ReasonAttemptsExhausted
		if errors.Is(err, ErrPermanent) {
			reason = ReasonPermanent
		}
		r.markDead(c, r.redact(err.Error()), reason)
	default:
		r.markRetry(c, r.redact(err.Error()))
	}
	return false
}

// deliver calls the Deliverer with a timeout and turns a panic into an error.
func (r *Relay) deliver(ctx context.Context, c claimed) (err error) {
	defer func() {
		if p := recover(); p != nil {
			err = fmt.Errorf("deliverer panicked: %v", p)
		}
	}()
	dctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), r.deliverTimeout)
	defer cancel()
	return r.deliverer.Deliver(dctx, Delivery{ID: c.id, Topic: c.topic, Payload: c.payload, Attempt: c.attempts})
}

// claimTimeout bounds the claim statement once a connection has been obtained.
const claimTimeout = 30 * time.Second

// writeTimeout bounds each outcome write. The lease budget counts it (see NewRelay).
const writeTimeout = 5 * time.Second

func (r *Relay) writeCtx() (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.Background(), writeTimeout)
}

// perEventBudget is the longest one claimed event can hold its worker: the delivery, every try of
// the confirmation write and the waits between tries.
func (r *Relay) perEventBudget() time.Duration {
	b := r.deliverTimeout + time.Duration(len(r.confirmDelays)+1)*writeTimeout
	for _, d := range r.confirmDelays {
		b += d
	}
	return b
}

// fenced runs an outcome write that only applies if the row is still the claimed one. A false
// result means the row changed while the delivery was in the air: the outcome is discarded.
func (r *Relay) fenced(c claimed, kind Kind, reason, lost, sql string, args ...any) bool {
	ctx, cancel := r.writeCtx()
	defer cancel()
	all := append([]any{c.id, c.claim}, args...)
	tag, err := r.pool.Exec(ctx, sql, all...)
	if err != nil {
		r.log.Error("relevo: could not record outcome; the row stays leased and will be retried",
			"event", c.id, "outcome", lost, "err", r.redact(err.Error()))
		r.observe(Observation{Kind: KindWriteFailed, Topic: c.topic, Reason: lost})
		return false
	}
	if tag.RowsAffected() == 0 {
		r.log.Warn("relevo: row changed while the delivery was in flight; outcome discarded",
			"event", c.id, "outcome", lost)
		r.observe(Observation{Kind: KindDiscarded, Topic: c.topic, Reason: lost})
		return false
	}
	r.observe(Observation{Kind: kind, Topic: c.topic, Attempt: c.attempts, Duration: c.took, Reason: reason})
	return true
}

// markSent retries only the write, never the delivery: the event already left.
func (r *Relay) markSent(c claimed) bool {
	const q = `UPDATE relevo_outbox
	              SET status = 'SENT', sent_at = now(), last_error = NULL, updated_at = now()
	            WHERE id = $1 AND status = 'PENDING' AND claims = $2`
	for i := 0; ; i++ {
		ctx, cancel := r.writeCtx()
		tag, err := r.pool.Exec(ctx, q, c.id, c.claim)
		cancel()
		if err == nil {
			if tag.RowsAffected() == 0 {
				r.log.Warn("relevo: row changed while the delivery was in flight; confirmation discarded", "event", c.id)
				r.observe(Observation{Kind: KindDiscarded, Topic: c.topic, Reason: ReasonSent})
				return false
			}
			r.observe(Observation{Kind: KindSent, Topic: c.topic, Attempt: c.attempts, Duration: c.took})
			return true
		}
		if i >= len(r.confirmDelays) {
			// Delivered but not recorded: never DEAD. The lease expires and the event is
			// redelivered (at-least-once); the receiver dedups by Delivery.ID.
			r.log.Error("relevo: delivered but could not record SENT; left to its lease",
				"event", c.id, "err", r.redact(err.Error()))
			r.observe(Observation{Kind: KindWriteFailed, Topic: c.topic, Reason: ReasonSent})
			return false
		}
		time.Sleep(r.confirmDelays[i])
	}
}

func (r *Relay) markDead(c claimed, lastError, why string) {
	r.fenced(c, KindDead, why, ReasonDead,
		`UPDATE relevo_outbox SET status = 'DEAD', last_error = $3, updated_at = now()
		  WHERE id = $1 AND status = 'PENDING' AND claims = $2`, lastError)
}

func (r *Relay) markUnavailable(c claimed) {
	r.fenced(c, KindUnavailable, "", ReasonUnavailable,
		`UPDATE relevo_outbox
		    SET attempts = GREATEST(attempts - 1, 0),
		        next_attempt_at = now() + make_interval(secs => $3),
		        updated_at = now()
		  WHERE id = $1 AND status = 'PENDING' AND claims = $2`, r.unavailableWait.Seconds())
}

func (r *Relay) markRetry(c claimed, reason string) {
	r.fenced(c, KindRetry, "", ReasonRetry,
		`UPDATE relevo_outbox
		    SET next_attempt_at = now() + make_interval(secs => $3),
		        last_error = $4, updated_at = now()
		  WHERE id = $1 AND status = 'PENDING' AND claims = $2`,
		r.backoff(c.attempts).Seconds(), reason)
}

// backoff is min(max, base * 2^(attempts-1)).
func (r *Relay) backoff(attempts int) time.Duration {
	d := r.retryBase
	for i := 1; i < attempts && d < r.retryMax; i++ {
		d *= 2
	}
	if d > r.retryMax {
		d = r.retryMax
	}
	return d
}

// Start runs the relay in the background until Stop. Calling Start twice is a no-op.
func (r *Relay) Start(ctx context.Context) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.stop != nil {
		return
	}
	stop, done := make(chan struct{}), make(chan struct{})
	r.stop, r.done = stop, done

	wakes := make([]chan struct{}, r.strategy.workers)
	var wg sync.WaitGroup
	for i := range wakes {
		wakes[i] = make(chan struct{}, 1)
		wg.Add(1)
		go func(wake <-chan struct{}) { defer wg.Done(); r.loop(ctx, stop, wake) }(wakes[i])
	}
	if r.strategy.listen {
		wg.Add(1)
		go func() { defer wg.Done(); r.listenLoop(ctx, stop, wakes) }()
	}
	go func() { wg.Wait(); close(done) }()
}

func (r *Relay) loop(ctx context.Context, stop chan struct{}, wake <-chan struct{}) {
	t := time.NewTicker(r.strategy.interval)
	defer t.Stop()
	// runCtx ends when Stop is requested, so a worker waiting for a pooled connection is released.
	// Deliveries already claimed are not affected: they run detached from it (see process).
	runCtx, cancelRun := context.WithCancel(ctx)
	defer cancelRun()
	go func() {
		select {
		case <-stop:
			cancelRun()
		case <-runCtx.Done():
		}
	}()
	for {
		// Stop wins over a ready ticker: a select picks among ready cases at random, so the
		// request is checked on its own before every run.
		select {
		case <-stop:
			return
		case <-ctx.Done():
			return
		default:
		}
		_, claimedN, err := r.run(runCtx)
		if err != nil && runCtx.Err() == nil {
			r.log.Error("relevo: run failed", "err", r.redact(err.Error()))
		}
		if err == nil && claimedN >= r.batchSize {
			continue // a full batch: more is probably due, do not wait for a tick or a wake-up
		}
		select {
		case <-stop:
			return
		case <-ctx.Done():
			return
		case <-t.C:
		case <-wake:
		}
	}
}

// listenLoop keeps one LISTEN connection alive and wakes every worker on each notification. While
// it is down the workers keep polling at the fallback interval. Reconnection waits grow
// (listenDelay, with jitter) while the database stays unreachable and start over after any
// connection that reached LISTEN.
func (r *Relay) listenLoop(ctx context.Context, stop chan struct{}, wakes []chan struct{}) {
	attempt := 0
	for {
		select {
		case <-stop:
			return
		case <-ctx.Done():
			return
		default:
		}
		connected, err := r.listenOnce(ctx, stop, wakes)
		select {
		case <-stop:
			return
		case <-ctx.Done():
			return
		default:
		}
		if connected {
			attempt = 0
			// Only a connection that had reached LISTEN can be "lost"; failing to connect at all
			// shows up as claim failures and in the logs.
			r.observe(Observation{Kind: KindListenerLost})
		}
		wait := reconnectWait(attempt, rand.Float64())
		attempt++
		r.log.Warn("relevo: listener lost; polling continues and it will reconnect",
			"retry_in", wait.Round(time.Millisecond), "err", r.redact(fmt.Sprint(err)))
		select {
		case <-stop:
			return
		case <-ctx.Done():
			return
		case <-time.After(wait):
		}
	}
}

func wakeAll(wakes []chan struct{}) {
	for _, w := range wakes {
		select {
		case w <- struct{}{}:
		default: // already pending: wake-ups coalesce
		}
	}
}

func (r *Relay) listenOnce(ctx context.Context, stop chan struct{}, wakes []chan struct{}) (connected bool, err error) {
	pc, err := r.pool.Acquire(ctx)
	if err != nil {
		return false, err
	}
	// Hijack: the connection leaves the pool, so a LISTEN never leaks into it, and we close it.
	conn := pc.Hijack()
	defer func() {
		cctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = conn.Close(cctx)
	}()

	lctx, cancel := context.WithCancel(ctx)
	defer cancel()
	go func() {
		select {
		case <-stop:
			cancel()
		case <-lctx.Done():
		}
	}()

	if _, err := conn.Exec(lctx, "LISTEN "+notifyChannel); err != nil {
		return false, err
	}
	// Anything published before the LISTEN took effect (or while we were disconnected) sent no
	// notification we could hear: wake the workers once so they look.
	wakeAll(wakes)
	for {
		if _, err := conn.WaitForNotification(lctx); err != nil {
			return true, err
		}
		wakeAll(wakes)
	}
}

// Stop stops claiming and waits for the deliveries in flight, up to ctx. Close the pool only
// after it returns. It is safe to call again after a timeout to keep waiting, and from several
// goroutines at once.
func (r *Relay) Stop(ctx context.Context) error {
	// The close happens under the mutex: two concurrent Stop calls must not both close the channel.
	r.mu.Lock()
	stop, done := r.stop, r.done
	if stop != nil {
		select {
		case <-stop:
		default:
			close(stop)
		}
	}
	r.mu.Unlock()
	if stop == nil {
		return nil
	}
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return fmt.Errorf("relevo: stop: deliveries still in flight: %w", ctx.Err())
	}
}
