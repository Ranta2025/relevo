package promobs_test

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/Ranta2025/relevo"
	"github.com/Ranta2025/relevo/promobs"
)

func newObserver(t *testing.T) (*promobs.Observer, *prometheus.Registry) {
	t.Helper()
	reg := prometheus.NewRegistry()
	o, err := promobs.New(reg)
	if err != nil {
		t.Fatal(err)
	}
	return o, reg
}

func TestCountersAndHistogramFollowTheObservations(t *testing.T) {
	o, reg := newObserver(t)
	for _, ob := range []relevo.Observation{
		{Kind: relevo.KindClaimed, Count: 3},
		{Kind: relevo.KindSent, Topic: "order.created", Attempt: 1, Duration: 20 * time.Millisecond},
		{Kind: relevo.KindSent, Topic: "order.created", Attempt: 2, Duration: 40 * time.Millisecond},
		{Kind: relevo.KindRetry, Topic: "order.created", Attempt: 1, Duration: time.Second},
		{Kind: relevo.KindDead, Topic: "order.created", Attempt: 3, Duration: time.Second, Reason: relevo.ReasonPermanent},
		{Kind: relevo.KindUnavailable, Topic: "invoice.paid", Attempt: 1},
		{Kind: relevo.KindDiscarded, Topic: "order.created", Reason: relevo.ReasonSent},
		{Kind: relevo.KindWriteFailed, Topic: "order.created", Reason: relevo.ReasonSent},
		{Kind: relevo.KindClaimFailed},
		{Kind: relevo.KindListenerLost},
		{Kind: relevo.KindListenerLost},
	} {
		o.Observe(ob)
	}

	want := `
# HELP relevo_claim_failures_total Claim queries that failed (database unreachable, for example).
# TYPE relevo_claim_failures_total counter
relevo_claim_failures_total 1
# HELP relevo_dead_events_total Events that gave up, by topic and reason.
# TYPE relevo_dead_events_total counter
relevo_dead_events_total{reason="permanent",topic="order.created"} 1
# HELP relevo_deliveries_total Delivery attempts by topic and outcome (sent, retry, dead, unavailable).
# TYPE relevo_deliveries_total counter
relevo_deliveries_total{outcome="dead",topic="order.created"} 1
relevo_deliveries_total{outcome="retry",topic="order.created"} 1
relevo_deliveries_total{outcome="sent",topic="order.created"} 2
relevo_deliveries_total{outcome="unavailable",topic="invoice.paid"} 1
# HELP relevo_events_claimed_total Events taken from the outbox.
# TYPE relevo_events_claimed_total counter
relevo_events_claimed_total 3
# HELP relevo_listener_disconnects_total Times the LISTEN connection dropped.
# TYPE relevo_listener_disconnects_total counter
relevo_listener_disconnects_total 2
# HELP relevo_outcome_write_failures_total Outcomes that could not be recorded and stay under their lease, by outcome.
# TYPE relevo_outcome_write_failures_total counter
relevo_outcome_write_failures_total{outcome="sent"} 1
# HELP relevo_outcomes_discarded_total Outcomes dropped because the row changed during the delivery, by outcome.
# TYPE relevo_outcomes_discarded_total counter
relevo_outcomes_discarded_total{outcome="sent"} 1
`
	names := []string{
		"relevo_claim_failures_total", "relevo_dead_events_total", "relevo_deliveries_total",
		"relevo_events_claimed_total", "relevo_listener_disconnects_total",
		"relevo_outcome_write_failures_total", "relevo_outcomes_discarded_total",
	}
	if err := testutil.GatherAndCompare(reg, strings.NewReader(want), names...); err != nil {
		t.Fatal(err)
	}

	mfs, err := reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	var found bool
	for _, mf := range mfs {
		if mf.GetName() != "relevo_delivery_duration_seconds" {
			continue
		}
		for _, m := range mf.GetMetric() {
			lbl := map[string]string{}
			for _, l := range m.GetLabel() {
				lbl[l.GetName()] = l.GetValue()
			}
			if lbl["outcome"] == "sent" && lbl["topic"] == "order.created" {
				found = true
				if m.GetHistogram().GetSampleCount() != 2 {
					t.Fatalf("sent histogram count = %d, want 2", m.GetHistogram().GetSampleCount())
				}
			}
		}
	}
	if !found {
		t.Fatal("no duration histogram for sent/order.created")
	}
}

func TestNoMetricCarriesAnEventIDOrPayload(t *testing.T) {
	o, reg := newObserver(t)
	o.Observe(relevo.Observation{Kind: relevo.KindSent, Topic: "t", Attempt: 1, Duration: time.Millisecond})
	mfs, _ := reg.Gather()
	allowed := map[string]bool{"topic": true, "outcome": true, "reason": true}
	for _, mf := range mfs {
		for _, m := range mf.GetMetric() {
			for _, l := range m.GetLabel() {
				if !allowed[l.GetName()] {
					t.Fatalf("metric %s has label %q: only topic, outcome and reason are allowed", mf.GetName(), l.GetName())
				}
			}
		}
	}
}

func TestRegisteringTwiceOnTheSameRegistryIsAnError(t *testing.T) {
	_, reg := newObserver(t)
	if _, err := promobs.New(reg); err == nil {
		t.Fatal("second New on the same registry must fail, not panic")
	}
}

func TestStatsCollectorExposesTheGauges(t *testing.T) {
	reg := prometheus.NewRegistry()
	src := func() (relevo.OutboxStats, error) {
		return relevo.OutboxStats{Pending: 5, Due: 2, Dead: 1, OldestPendingAge: 90 * time.Second}, nil
	}
	if err := promobs.RegisterStatsFunc(reg, src); err != nil {
		t.Fatal(err)
	}
	want := `
# HELP relevo_outbox_dead Events that gave up and need a human.
# TYPE relevo_outbox_dead gauge
relevo_outbox_dead 1
# HELP relevo_outbox_due Pending events ready to be claimed now.
# TYPE relevo_outbox_due gauge
relevo_outbox_due 2
# HELP relevo_outbox_oldest_pending_age_seconds Age of the oldest pending event, 0 when none.
# TYPE relevo_outbox_oldest_pending_age_seconds gauge
relevo_outbox_oldest_pending_age_seconds 90
# HELP relevo_outbox_pending Events not yet delivered, retries and leased ones included.
# TYPE relevo_outbox_pending gauge
relevo_outbox_pending 5
`
	if err := testutil.GatherAndCompare(reg, strings.NewReader(want)); err != nil {
		t.Fatal(err)
	}
}

func TestStatsCollectorFailureIsAScrapeErrorNotAFakeZero(t *testing.T) {
	reg := prometheus.NewRegistry()
	boom := errors.New("db down")
	if err := promobs.RegisterStatsFunc(reg, func() (relevo.OutboxStats, error) { return relevo.OutboxStats{}, boom }); err != nil {
		t.Fatal(err)
	}
	if _, err := reg.Gather(); err == nil || !strings.Contains(err.Error(), "db down") {
		t.Fatalf("Gather err = %v, want it to surface the stats error instead of reporting zeros", err)
	}
}

// Review R1/R2-001/R3-001: a failed New must not leave the collectors it already registered.
// (The Prometheus registry keeps the name's help and labels fixed for the life of the process even
// after Unregister, so a clash with another metric of the same name is fixed at the clash, not by
// retrying New; that is client_golang's documented behaviour.)
func TestNewLeavesNothingRegisteredWhenItFails(t *testing.T) {
	reg := prometheus.NewRegistry()
	clash := prometheus.NewCounter(prometheus.CounterOpts{
		Name: "relevo_outcome_write_failures_total",
		Help: "Outcomes that could not be recorded and stay under their lease, by outcome."})
	// Same name and help but no label, so registering New's {outcome} collector conflicts.
	if err := reg.Register(clash); err != nil {
		t.Fatal(err)
	}
	if _, err := promobs.New(reg); err == nil {
		t.Fatal("New must fail when one of its metrics conflicts with an existing one")
	}
	reg.Unregister(clash)

	// The collectors New registered before the clash must be gone: the same descriptors register.
	claimed := prometheus.NewCounter(prometheus.CounterOpts{
		Name: "relevo_events_claimed_total", Help: "Events taken from the outbox."})
	if err := reg.Register(claimed); err != nil {
		t.Fatalf("New left relevo_events_claimed_total registered after failing: %v", err)
	}
	reg.Unregister(claimed)
}
