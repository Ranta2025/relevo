// Package natsdeliver delivers relevo events to NATS JetStream.
//
// Duplicate window: redelivery safety rests on the stream dropping a repeated Nats-Msg-Id. The
// stream's Duplicates window (2 minutes by default in NATS) must be longer than the longest time
// the relay can take to redeliver an event: its lease plus its retry backoff. A shorter window
// lets a redelivered event be stored twice while the outbox shows a single SENT row; make the
// receiver idempotent too (relevo.ProcessOnce) if the window cannot be guaranteed.
package natsdeliver

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/Ranta2025/relevo"
)

// Option configures a Deliverer.
type Option func(*Deliverer)

// WithSubject maps an event topic to a NATS subject. Default: the topic itself.
func WithSubject(f func(topic string) string) Option { return func(d *Deliverer) { d.subject = f } }

// WithPublishTimeout bounds one publish (connect, send and wait for the stream's ack). Default 5s.
// A non-positive value is ignored: it would expire every publish at once, which reads as "broker
// unavailable" and would stall delivery without ever spending an attempt.
func WithPublishTimeout(t time.Duration) Option {
	return func(d *Deliverer) {
		if t > 0 {
			d.timeout = t
		}
	}
}

// Deliverer publishes each event to JetStream with the event id as Nats-Msg-Id, so the stream
// drops a redelivered duplicate inside its duplicate window.
type Deliverer struct {
	js      jetstream.JetStream
	subject func(string) string
	timeout time.Duration
}

var _ relevo.Deliverer = (*Deliverer)(nil)

// New returns a Deliverer on js.
func New(js jetstream.JetStream, opts ...Option) *Deliverer {
	d := &Deliverer{js: js, subject: func(t string) string { return t }, timeout: 5 * time.Second}
	for _, o := range opts {
		o(d)
	}
	return d
}

// Deliver publishes dl and waits for the stream's acknowledgement.
//
// Error mapping, so the relay applies the right retry policy:
//   - the broker cannot be reached (closed or draining connection, no servers, timeout): wrapped
//     relevo.ErrUnavailable, so the attempt is refunded and an outage does not burn the budget;
//   - the payload or subject can never be accepted (over the server limit, bad subject): wrapped
//     relevo.ErrPermanent, so the event goes straight to DEAD;
//   - anything else (for example no stream captures the subject, which an operator can fix by
//     creating it) is returned as a plain, retryable error.
func (d *Deliverer) Deliver(ctx context.Context, dl relevo.Delivery) error {
	pctx, cancel := context.WithTimeout(ctx, d.timeout)
	defer cancel()

	_, err := d.js.Publish(pctx, d.subject(dl.Topic), dl.Payload, jetstream.WithMsgID(dl.ID))
	if err == nil {
		return nil // a duplicate inside the stream's window is acknowledged too: that is success
	}
	return classify(err)
}

// classify wraps a publish error with the relay sentinel that selects its retry policy.
func classify(err error) error {
	switch {
	case errors.Is(err, nats.ErrMaxPayload), errors.Is(err, nats.ErrBadSubject):
		return fmt.Errorf("natsdeliver: %w: %w", relevo.ErrPermanent, err)
	case isUnreachable(err):
		return fmt.Errorf("natsdeliver: %w: %w", relevo.ErrUnavailable, err)
	}
	return fmt.Errorf("natsdeliver: publish: %w", err)
}

func isUnreachable(err error) bool {
	for _, target := range []error{
		nats.ErrConnectionClosed, nats.ErrConnectionDraining, nats.ErrDisconnected,
		nats.ErrConnectionReconnecting,
		nats.ErrNoServers, nats.ErrTimeout, nats.ErrReconnectBufExceeded,
		context.DeadlineExceeded,
	} {
		if errors.Is(err, target) {
			return true
		}
	}
	return false
}
