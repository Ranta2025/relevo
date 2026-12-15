package relevo

import "time"

// Kind says what happened in an Observation.
type Kind string

// The decisions the relay reports. Every claimed event ends in exactly one of Sent, Retry, Dead,
// Unavailable, Discarded or WriteFailed.
const (
	KindClaimed      Kind = "claimed"       // events taken from the outbox (Count)
	KindSent         Kind = "sent"          // delivered and recorded as SENT
	KindRetry        Kind = "retry"         // delivery failed, another attempt is scheduled
	KindDead         Kind = "dead"          // gave up; Reason says why
	KindUnavailable  Kind = "unavailable"   // destination down: the attempt is refunded
	KindDiscarded    Kind = "discarded"     // the row changed during the delivery; Reason names the lost outcome
	KindWriteFailed  Kind = "write_failed"  // the outcome could not be recorded and stays under its lease; Reason names it
	KindClaimFailed  Kind = "claim_failed"  // the claim query failed (database unreachable, for example)
	KindListenerLost Kind = "listener_lost" // an established LISTEN connection dropped; it will reconnect (never reported for a failed first connect)
)

// Reasons. For KindDead they say why the event gave up; for KindDiscarded and KindWriteFailed they
// name the outcome that was lost.
const (
	ReasonPermanent           = "permanent"             // the deliverer returned ErrPermanent
	ReasonAttemptsExhausted   = "attempts_exhausted"    // the last allowed attempt failed
	ReasonMaxAttemptsExceeded = "max_attempts_exceeded" // attempts were spent without ever recording a result

	ReasonSent        = "sent"
	ReasonRetry       = "retry"
	ReasonDead        = "dead"
	ReasonUnavailable = "unavailable"
)

// Observation is one decision of the relay. Fields not meaningful for a Kind are zero. It never
// carries the event id or payload, so it is safe to turn into metric labels (the topic is the only
// label-like field, and topics are chosen by the application).
type Observation struct {
	Kind     Kind
	Topic    string
	Attempt  int           // attempt number of the delivery (Sent, Retry, Dead, Unavailable)
	Duration time.Duration // time spent in the Deliverer (Sent, Retry, Dead, Unavailable)
	Count    int           // events claimed (Claimed)
	Reason   string
}

// Observer receives the decisions of the relay. It is called on the delivery path: it must be fast
// and must not block, or it slows deliveries down. A panic in it is caught and ignored; it never
// affects delivery. Calls can come from several goroutines at once.
type Observer interface {
	Observe(Observation)
}

// ObserverFunc adapts a function to an Observer.
type ObserverFunc func(Observation)

// Observe calls f.
func (f ObserverFunc) Observe(o Observation) { f(o) }

// WithObserver sets the observer. The default observes nothing.
func WithObserver(o Observer) Option { return func(r *Relay) { r.observer = o } }

func (r *Relay) observe(o Observation) {
	if r.observer == nil {
		return
	}
	defer func() {
		if p := recover(); p != nil {
			r.log.Error("relevo: observer panicked; ignored", "kind", string(o.Kind), "panic", p)
		}
	}()
	r.observer.Observe(o)
}
