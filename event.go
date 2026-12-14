// Package relevo stores events in the caller's Postgres transaction and delivers them reliably.
package relevo

import (
	"encoding/json"
	"errors"
)

// ErrInvalidEvent is returned by Publish when the event cannot be stored.
var ErrInvalidEvent = errors.New("relevo: invalid event")

// Event is one fact to deliver. DedupKey is optional: two publishes with the same
// (Topic, DedupKey) store a single event.
//
// A repeated DedupKey keeps the FIRST payload and silently ignores the new one: use a key that
// identifies the content, not just the entity, if the payload can change.
//
// Under REPEATABLE READ or SERIALIZABLE, publishing a key that another transaction committed
// after this one took its snapshot fails with a serialization failure (SQLSTATE 40001); retry the
// whole transaction, as for any other serialization failure. Payloads may not contain the NUL
// character (Postgres jsonb cannot store it): Publish returns ErrInvalidEvent.
type Event struct {
	Topic    string
	DedupKey string
	Payload  json.RawMessage
}
