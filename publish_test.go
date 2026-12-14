package relevo_test

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/jackc/pgx/v5"

	"github.com/Ranta2025/relevo"
)

// freshTable migrates and empties the outbox so each test starts from a known state.
func freshTable(t *testing.T) {
	t.Helper()
	ctx := context.Background()
	if err := relevo.Migrate(ctx, testPool); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	if _, err := testPool.Exec(ctx, `TRUNCATE relevo_outbox`); err != nil {
		t.Fatalf("truncate: %v", err)
	}
}

func count(t *testing.T) int {
	t.Helper()
	var n int
	if err := testPool.QueryRow(context.Background(), `SELECT count(*) FROM relevo_outbox`).Scan(&n); err != nil {
		t.Fatalf("count: %v", err)
	}
	return n
}

// publishIn runs Publish inside a transaction and commits or rolls back as asked.
func publishIn(t *testing.T, e relevo.Event, commit bool) (string, error) {
	t.Helper()
	ctx := context.Background()
	tx, err := testPool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	id, perr := relevo.Publish(ctx, tx, e)
	if perr != nil || !commit {
		_ = tx.Rollback(ctx)
		return id, perr
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit: %v", err)
	}
	return id, nil
}

func TestPublishStoresPendingEventOnCommit(t *testing.T) {
	freshTable(t)

	id, err := publishIn(t, relevo.Event{Topic: "order.created", Payload: json.RawMessage(`{"order":7}`)}, true)
	if err != nil {
		t.Fatalf("publish: %v", err)
	}

	var topic, status string
	var attempts int
	var payload []byte
	err = testPool.QueryRow(context.Background(),
		`SELECT topic, status, attempts, payload FROM relevo_outbox WHERE id = $1`, id).
		Scan(&topic, &status, &attempts, &payload)
	if err != nil {
		t.Fatalf("select: %v", err)
	}
	if topic != "order.created" || status != "PENDING" || attempts != 0 {
		t.Fatalf("got topic=%q status=%q attempts=%d", topic, status, attempts)
	}
	var got map[string]int
	if err := json.Unmarshal(payload, &got); err != nil || got["order"] != 7 {
		t.Fatalf("payload = %s (%v)", payload, err)
	}
}

func TestPublishRollbackLeavesNoEvent(t *testing.T) {
	freshTable(t)

	if _, err := publishIn(t, relevo.Event{Topic: "order.created", Payload: json.RawMessage(`{}`)}, false); err != nil {
		t.Fatalf("publish: %v", err)
	}
	if n := count(t); n != 0 {
		t.Fatalf("rolled-back transaction left %d rows", n)
	}
}

func TestPublishSameDedupKeyStoresOnceAndReturnsSameID(t *testing.T) {
	freshTable(t)
	e := relevo.Event{Topic: "invoice.paid", DedupKey: "inv-1", Payload: json.RawMessage(`{"n":1}`)}

	first, err := publishIn(t, e, true)
	if err != nil {
		t.Fatalf("first: %v", err)
	}
	second, err := publishIn(t, e, true)
	if err != nil {
		t.Fatalf("second: %v", err)
	}
	if first != second {
		t.Fatalf("ids differ: %s vs %s", first, second)
	}
	if n := count(t); n != 1 {
		t.Fatalf("rows = %d, want 1", n)
	}
}

func TestPublishSameDedupKeyOnDifferentTopicsStoresBoth(t *testing.T) {
	freshTable(t)

	if _, err := publishIn(t, relevo.Event{Topic: "a", DedupKey: "k", Payload: json.RawMessage(`{}`)}, true); err != nil {
		t.Fatal(err)
	}
	if _, err := publishIn(t, relevo.Event{Topic: "b", DedupKey: "k", Payload: json.RawMessage(`{}`)}, true); err != nil {
		t.Fatal(err)
	}
	if n := count(t); n != 2 {
		t.Fatalf("rows = %d, want 2", n)
	}
}

func TestPublishWithoutDedupKeyNeverCollapses(t *testing.T) {
	freshTable(t)
	e := relevo.Event{Topic: "tick", Payload: json.RawMessage(`{}`)}

	for i := 0; i < 3; i++ {
		if _, err := publishIn(t, e, true); err != nil {
			t.Fatal(err)
		}
	}
	if n := count(t); n != 3 {
		t.Fatalf("rows = %d, want 3", n)
	}
}

func TestPublishRejectsInvalidEventsAndLeavesTableUnchanged(t *testing.T) {
	cases := map[string]relevo.Event{
		"empty topic":     {Topic: "", Payload: json.RawMessage(`{}`)},
		"blank topic":     {Topic: "   ", Payload: json.RawMessage(`{}`)},
		"nil payload":     {Topic: "t"},
		"invalid json":    {Topic: "t", Payload: json.RawMessage(`{nope`)},
		"empty dedup key": {Topic: "t", DedupKey: " ", Payload: json.RawMessage(`{}`)},
		// Postgres jsonb cannot store a NUL character: it must be refused before the insert,
		// which would abort the caller's transaction.
		"NUL in a string": {Topic: "t", Payload: json.RawMessage(`{"a":"x\u0000y"}`)},
		"NUL in a key":    {Topic: "t", Payload: json.RawMessage(`{"a\u0000":1}`)},
		"NUL nested":      {Topic: "t", Payload: json.RawMessage(`[{"deep":["ok","\u0000"]}]`)},
	}
	for name, e := range cases {
		t.Run(name, func(t *testing.T) {
			freshTable(t)
			_, err := publishIn(t, e, true)
			if !errors.Is(err, relevo.ErrInvalidEvent) {
				t.Fatalf("err = %v, want ErrInvalidEvent", err)
			}
			if n := count(t); n != 0 {
				t.Fatalf("rejected event left %d rows", n)
			}
		})
	}
}

func TestMigrateIsIdempotent(t *testing.T) {
	ctx := context.Background()
	for i := 0; i < 2; i++ {
		if err := relevo.Migrate(ctx, testPool); err != nil {
			t.Fatalf("migrate #%d: %v", i+1, err)
		}
	}
}

func TestDatabaseRejectsImpossibleStates(t *testing.T) {
	cases := map[string]string{
		"SENT without sent_at":    `INSERT INTO relevo_outbox (topic, payload, status) VALUES ('t', '{}', 'SENT')`,
		"DEAD without last_error": `INSERT INTO relevo_outbox (topic, payload, status) VALUES ('t', '{}', 'DEAD')`,
		"negative attempts":       `INSERT INTO relevo_outbox (topic, payload, attempts) VALUES ('t', '{}', -1)`,
		"unknown status":          `INSERT INTO relevo_outbox (topic, payload, status) VALUES ('t', '{}', 'LOST')`,
	}
	for name, q := range cases {
		t.Run(name, func(t *testing.T) {
			freshTable(t)
			if _, err := testPool.Exec(context.Background(), q); err == nil {
				t.Fatal("database accepted an impossible state")
			}
			if n := count(t); n != 0 {
				t.Fatalf("rows = %d, want 0", n)
			}
		})
	}
}

var _ pgx.Tx // keep the pgx import explicit for readers: Publish takes a pgx.Tx

// An escaped backslash followed by "u0000" is the plain text \u0000, not a NUL: still valid.
func TestPublishAcceptsALiteralBackslashU0000(t *testing.T) {
	freshTable(t)
	if _, err := publishIn(t, relevo.Event{Topic: "t", Payload: json.RawMessage(`{"a":"\\u0000"}`)}, true); err != nil {
		t.Fatalf("publish: %v", err)
	}
	if n := count(t); n != 1 {
		t.Fatalf("rows = %d, want 1", n)
	}
}

// A refused event must not poison the caller's transaction: later statements still work.
func TestPublishRefusalLeavesTheCallersTransactionUsable(t *testing.T) {
	freshTable(t)
	ctx := context.Background()
	tx, err := testPool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }() // never leave locks behind if an assertion fails
	if _, err := relevo.Publish(ctx, tx, relevo.Event{Topic: "t", Payload: json.RawMessage(`{"a":"\u0000"}`)}); !errors.Is(err, relevo.ErrInvalidEvent) {
		t.Fatalf("err = %v, want ErrInvalidEvent", err)
	}
	if _, err := relevo.Publish(ctx, tx, relevo.Event{Topic: "t", Payload: json.RawMessage(`{"ok":true}`)}); err != nil {
		t.Fatalf("transaction unusable after a refused event: %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit: %v", err)
	}
	if n := count(t); n != 1 {
		t.Fatalf("rows = %d, want 1", n)
	}
}
