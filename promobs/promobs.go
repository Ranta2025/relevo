// Package promobs exposes Relevo as Prometheus metrics. It lives apart from the core so that only
// the programs that want Prometheus import its dependency.
//
//	reg := prometheus.DefaultRegisterer
//	obs, _ := promobs.New(reg)                 // counters and latency, fed by the relay
//	_ = promobs.RegisterStats(reg, pool)       // outbox gauges, read from the database on each scrape
//	relay, _ := relevo.NewRelay(pool, d, relevo.WithObserver(obs))
//
// Labels are limited to topic, outcome and reason; the event id never becomes a label.
package promobs

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/Ranta2025/relevo"
)

// Observer turns relay observations into Prometheus metrics. It implements relevo.Observer.
type Observer struct {
	claimed       prometheus.Counter
	deliveries    *prometheus.CounterVec
	duration      *prometheus.HistogramVec
	dead          *prometheus.CounterVec
	discarded     *prometheus.CounterVec
	writeFailures *prometheus.CounterVec
	claimFailures prometheus.Counter
	listenerLost  prometheus.Counter
}

// New creates the metrics and registers them. It returns an error (it does not panic) when they
// are already registered on reg.
func New(reg prometheus.Registerer) (*Observer, error) {
	o := &Observer{
		claimed: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "relevo_events_claimed_total", Help: "Events taken from the outbox."}),
		deliveries: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "relevo_deliveries_total",
			Help: "Delivery attempts by topic and outcome (sent, retry, dead, unavailable)."}, []string{"topic", "outcome"}),
		duration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name: "relevo_delivery_duration_seconds",
			Help: "Time spent in the Deliverer, by topic and outcome.",
			// 5 ms, then x2.5 per bucket, 10 finite buckets up to ~19 s: finer at the low end
			// where a healthy fast destination lives, and past the default 30 s delivery timeout.
			Buckets: prometheus.ExponentialBuckets(0.005, 2.5, 10)}, []string{"topic", "outcome"}),
		dead: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "relevo_dead_events_total", Help: "Events that gave up, by topic and reason."}, []string{"topic", "reason"}),
		discarded: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "relevo_outcomes_discarded_total",
			Help: "Outcomes dropped because the row changed during the delivery, by outcome."}, []string{"outcome"}),
		writeFailures: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "relevo_outcome_write_failures_total",
			Help: "Outcomes that could not be recorded and stay under their lease, by outcome."}, []string{"outcome"}),
		claimFailures: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "relevo_claim_failures_total", Help: "Claim queries that failed (database unreachable, for example)."}),
		listenerLost: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "relevo_listener_disconnects_total", Help: "Times the LISTEN connection dropped."}),
	}
	// Registering stops at the first conflict and removes what it had registered, so a failed New
	// leaves no metric behind. (Prometheus keeps a metric name's help and labels fixed for the
	// process even after Unregister, so a name clash has to be resolved at the clashing metric.)
	var registered []prometheus.Collector
	for _, c := range []prometheus.Collector{o.claimed, o.deliveries, o.duration, o.dead, o.discarded,
		o.writeFailures, o.claimFailures, o.listenerLost} {
		if err := reg.Register(c); err != nil {
			for _, done := range registered {
				reg.Unregister(done)
			}
			return nil, err
		}
		registered = append(registered, c)
	}
	return o, nil
}

// Observe implements relevo.Observer.
func (o *Observer) Observe(ob relevo.Observation) {
	switch ob.Kind {
	case relevo.KindClaimed:
		o.claimed.Add(float64(ob.Count))
	case relevo.KindSent, relevo.KindRetry, relevo.KindDead, relevo.KindUnavailable:
		outcome := string(ob.Kind)
		o.deliveries.WithLabelValues(ob.Topic, outcome).Inc()
		o.duration.WithLabelValues(ob.Topic, outcome).Observe(ob.Duration.Seconds())
		if ob.Kind == relevo.KindDead {
			o.dead.WithLabelValues(ob.Topic, ob.Reason).Inc()
		}
	case relevo.KindDiscarded:
		o.discarded.WithLabelValues(ob.Reason).Inc()
	case relevo.KindWriteFailed:
		o.writeFailures.WithLabelValues(ob.Reason).Inc()
	case relevo.KindClaimFailed:
		o.claimFailures.Inc()
	case relevo.KindListenerLost:
		o.listenerLost.Inc()
	}
}

// statsTimeout bounds the database read of one scrape.
const statsTimeout = 5 * time.Second

// RegisterStats registers the outbox gauges, read from the database with relevo.Stats on every
// scrape. A failed read makes that scrape report an error instead of fake zeros.
func RegisterStats(reg prometheus.Registerer, pool *pgxpool.Pool) error {
	return RegisterStatsFunc(reg, func() (relevo.OutboxStats, error) {
		ctx, cancel := context.WithTimeout(context.Background(), statsTimeout)
		defer cancel()
		return relevo.Stats(ctx, pool)
	})
}

// RegisterStatsFunc is RegisterStats with any source of snapshots.
func RegisterStatsFunc(reg prometheus.Registerer, source func() (relevo.OutboxStats, error)) error {
	return reg.Register(&statsCollector{
		source:  source,
		pending: prometheus.NewDesc("relevo_outbox_pending", "Events not yet delivered, retries and leased ones included.", nil, nil),
		due:     prometheus.NewDesc("relevo_outbox_due", "Pending events ready to be claimed now.", nil, nil),
		dead:    prometheus.NewDesc("relevo_outbox_dead", "Events that gave up and need a human.", nil, nil),
		oldest:  prometheus.NewDesc("relevo_outbox_oldest_pending_age_seconds", "Age of the oldest pending event, 0 when none.", nil, nil),
	})
}

type statsCollector struct {
	source                     func() (relevo.OutboxStats, error)
	pending, due, dead, oldest *prometheus.Desc
}

func (c *statsCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- c.pending
	ch <- c.due
	ch <- c.dead
	ch <- c.oldest
}

func (c *statsCollector) Collect(ch chan<- prometheus.Metric) {
	s, err := c.source()
	if err != nil {
		for _, d := range []*prometheus.Desc{c.pending, c.due, c.dead, c.oldest} {
			ch <- prometheus.NewInvalidMetric(d, err)
		}
		return
	}
	ch <- prometheus.MustNewConstMetric(c.pending, prometheus.GaugeValue, float64(s.Pending))
	ch <- prometheus.MustNewConstMetric(c.due, prometheus.GaugeValue, float64(s.Due))
	ch <- prometheus.MustNewConstMetric(c.dead, prometheus.GaugeValue, float64(s.Dead))
	ch <- prometheus.MustNewConstMetric(c.oldest, prometheus.GaugeValue, s.OldestPendingAge.Seconds())
}
