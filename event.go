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
type Event struct {
	Topic    string
	DedupKey string
	Payload  json.RawMessage
}
