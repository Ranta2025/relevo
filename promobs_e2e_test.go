package relevo_test

import (
	"context"
	"strings"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/Ranta2025/relevo"
	"github.com/Ranta2025/relevo/promobs"
)

// A real relay feeding the Prometheus adapter, and the gauges read from the real database.
func TestPrometheusEndToEnd(t *testing.T) {
	freshTable(t)
	reg := prometheus.NewRegistry()
	obs, err := promobs.New(reg)
	if err != nil {
		t.Fatal(err)
	}
	if err := promobs.RegisterStats(reg, testPool); err != nil {
		t.Fatal(err)
	}

	publishOne(t) // sent by the relay below; its id is not needed here
	deadID := publishOne(t)
	r := newRelay(t, deliverFunc(func(_ context.Context, d relevo.Delivery) error {
		if d.ID == deadID {
			return relevo.ErrPermanent
		}
		return nil
	}), relevo.WithObserver(obs))
	runOnce(t, r)

	want := `
# HELP relevo_outbox_dead Events that gave up and need a human.
# TYPE relevo_outbox_dead gauge
relevo_outbox_dead 1
# HELP relevo_outbox_pending Events not yet delivered, retries and leased ones included.
# TYPE relevo_outbox_pending gauge
relevo_outbox_pending 0
`
	if err := testutil.GatherAndCompare(reg, strings.NewReader(want), "relevo_outbox_dead", "relevo_outbox_pending"); err != nil {
		t.Fatal(err)
	}
	wantCounters := `
# HELP relevo_deliveries_total Delivery attempts by topic and outcome (sent, retry, dead, unavailable).
# TYPE relevo_deliveries_total counter
relevo_deliveries_total{outcome="dead",topic="order.created"} 1
relevo_deliveries_total{outcome="sent",topic="order.created"} 1
# HELP relevo_events_claimed_total Events taken from the outbox.
# TYPE relevo_events_claimed_total counter
relevo_events_claimed_total 2
`
	if err := testutil.GatherAndCompare(reg, strings.NewReader(wantCounters),
		"relevo_deliveries_total", "relevo_events_claimed_total"); err != nil {
		t.Fatal(err)
	}
}
