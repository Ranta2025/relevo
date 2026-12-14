package relevo

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/jackc/pgx/v5"
)

func (e Event) validate() error {
	switch {
	case strings.TrimSpace(e.Topic) == "":
		return fmt.Errorf("%w: topic is required", ErrInvalidEvent)
	case len(e.Payload) == 0:
		return fmt.Errorf("%w: payload is required", ErrInvalidEvent)
	case !json.Valid(e.Payload):
		return fmt.Errorf("%w: payload is not valid JSON", ErrInvalidEvent)
	case hasNUL(e.Payload):
		return fmt.Errorf("%w: payload contains a NUL character, which Postgres jsonb cannot store", ErrInvalidEvent)
	case e.DedupKey != "" && strings.TrimSpace(e.DedupKey) == "":
		return fmt.Errorf("%w: dedup key is blank", ErrInvalidEvent)
	}
	return nil
}

// hasNUL reports whether the (already valid) JSON holds a NUL in any string or object key.
// The raw escape cannot be searched as bytes: `\\u0000` (an escaped backslash) is plain text.
func hasNUL(raw json.RawMessage) bool {
	var v any
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	if err := dec.Decode(&v); err != nil {
		return false // json.Valid already accepted it; nothing more to refuse here
	}
	return containsNUL(v)
}

func containsNUL(v any) bool {
	switch x := v.(type) {
	case string:
		return strings.ContainsRune(x, 0)
	case []any:
		for _, e := range x {
			if containsNUL(e) {
				return true
			}
		}
	case map[string]any:
		for k, e := range x {
			if strings.ContainsRune(k, 0) || containsNUL(e) {
				return true
			}
		}
	}
	return false
}

// Publish stores e in the caller's transaction and returns the event id.
//
// The row commits or rolls back with the business change, so an event never exists for a change
// that did not happen and is never lost for one that did. When e.DedupKey was already published
// on the same topic, nothing new is stored and the existing event id is returned.
func Publish(ctx context.Context, tx pgx.Tx, e Event) (string, error) {
	if err := e.validate(); err != nil {
		return "", err
	}

	var dedup *string
	if e.DedupKey != "" {
		dedup = &e.DedupKey
	}

	var id string
	err := tx.QueryRow(ctx,
		`INSERT INTO relevo_outbox (topic, dedup_key, payload)
		 VALUES ($1, $2, $3)
		 ON CONFLICT (topic, dedup_key) WHERE dedup_key IS NOT NULL DO NOTHING
		 RETURNING id`, e.Topic, dedup, []byte(e.Payload)).Scan(&id)
	if err == nil {
		// Announce the new event. NOTIFY is delivered only when the transaction commits and is
		// dropped on rollback, so listeners never hear about an event that does not exist. It is
		// a wake-up hint only (empty payload: no topic leaks to other sessions, no size limit to hit):
		// the relay still finds events by polling if one is lost.
		if _, nerr := tx.Exec(ctx, `SELECT pg_notify($1, '')`, notifyChannel); nerr != nil {
			return "", fmt.Errorf("relevo: publish: notify: %w", nerr)
		}
	}
	if err == pgx.ErrNoRows {
		// Duplicate dedup key: hand back the event that already holds it.
		err = tx.QueryRow(ctx,
			`SELECT id FROM relevo_outbox WHERE topic = $1 AND dedup_key = $2`,
			e.Topic, e.DedupKey).Scan(&id)
	}
	if err != nil {
		return "", fmt.Errorf("relevo: publish: %w", err)
	}
	return id, nil
}
