package natsdeliver_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	tcnats "github.com/testcontainers/testcontainers-go/modules/nats"

	"github.com/Ranta2025/relevo"
	"github.com/Ranta2025/relevo/natsdeliver"
)

var natsURL string

func TestMain(m *testing.M) {
	os.Exit(run(m))
}

func run(m *testing.M) int {
	ctx := context.Background()
	ctr, err := tcnats.Run(ctx, "nats:2.10-alpine")
	if err != nil {
		fmt.Fprintln(os.Stderr, "start nats container:", err)
		return 1
	}
	defer func() { _ = ctr.Terminate(ctx) }()
	natsURL, err = ctr.ConnectionString(ctx)
	if err != nil {
		fmt.Fprintln(os.Stderr, "nats url:", err)
		return 1
	}
	return m.Run()
}

var seq int32

// fixture connects, creates a fresh stream on its own subject space and returns helpers.
type fixture struct {
	nc      *nats.Conn
	js      jetstream.JetStream
	stream  jetstream.Stream
	subject string // a subject the stream captures
}

func newFixture(t *testing.T) *fixture {
	t.Helper()
	n := atomic.AddInt32(&seq, 1)
	nc, err := nats.Connect(natsURL)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(nc.Close)
	js, err := jetstream.New(nc)
	if err != nil {
		t.Fatal(err)
	}
	name := fmt.Sprintf("EVT%d", n)
	st, err := js.CreateStream(context.Background(), jetstream.StreamConfig{
		Name: name, Subjects: []string{fmt.Sprintf("t%d.>", n)}, Duplicates: time.Minute,
	})
	if err != nil {
		t.Fatalf("create stream: %v", err)
	}
	return &fixture{nc: nc, js: js, stream: st, subject: fmt.Sprintf("t%d.order", n)}
}

func (f *fixture) msgCount(t *testing.T) uint64 {
	t.Helper()
	info, err := f.stream.Info(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	return info.State.Msgs
}

func TestDeliverPublishesPayloadWithTheEventIDAsMsgID(t *testing.T) {
	f := newFixture(t)
	d := natsdeliver.New(f.js)

	err := d.Deliver(context.Background(), relevo.Delivery{ID: "evt-1", Topic: f.subject, Payload: []byte(`{"n":1}`), Attempt: 1})
	if err != nil {
		t.Fatalf("Deliver: %v", err)
	}
	if n := f.msgCount(t); n != 1 {
		t.Fatalf("stream has %d messages, want 1", n)
	}
	msg, err := f.stream.GetMsg(context.Background(), 1)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(msg.Data, []byte(`{"n":1}`)) || msg.Subject != f.subject {
		t.Fatalf("stored %q on %q", msg.Data, msg.Subject)
	}
	if got := msg.Header.Get(nats.MsgIdHdr); got != "evt-1" {
		t.Fatalf("Nats-Msg-Id = %q, want evt-1", got)
	}
}

func TestRedeliveryOfTheSameEventIsDroppedByTheStream(t *testing.T) {
	f := newFixture(t)
	d := natsdeliver.New(f.js)
	dl := relevo.Delivery{ID: "evt-1", Topic: f.subject, Payload: []byte(`{}`), Attempt: 1}

	for i := 1; i <= 3; i++ {
		dl.Attempt = i
		if err := d.Deliver(context.Background(), dl); err != nil {
			t.Fatalf("delivery #%d: %v", i, err)
		}
	}
	if n := f.msgCount(t); n != 1 {
		t.Fatalf("stream has %d messages after 3 deliveries of one event, want 1", n)
	}

	if err := d.Deliver(context.Background(), relevo.Delivery{ID: "evt-2", Topic: f.subject, Payload: []byte(`{}`)}); err != nil {
		t.Fatal(err)
	}
	if n := f.msgCount(t); n != 2 {
		t.Fatalf("a different event must be stored: %d messages, want 2", n)
	}
}

func TestWithSubjectMapsTheTopic(t *testing.T) {
	f := newFixture(t)
	d := natsdeliver.New(f.js, natsdeliver.WithSubject(func(topic string) string { return f.subject }))
	if err := d.Deliver(context.Background(), relevo.Delivery{ID: "e", Topic: "anything", Payload: []byte(`{}`)}); err != nil {
		t.Fatalf("Deliver: %v", err)
	}
	if n := f.msgCount(t); n != 1 {
		t.Fatalf("messages = %d, want 1", n)
	}
}

func TestClosedConnectionIsUnavailable(t *testing.T) {
	f := newFixture(t)
	d := natsdeliver.New(f.js, natsdeliver.WithPublishTimeout(time.Second))
	f.nc.Close()

	err := d.Deliver(context.Background(), relevo.Delivery{ID: "e", Topic: f.subject, Payload: []byte(`{}`)})
	if !errors.Is(err, relevo.ErrUnavailable) {
		t.Fatalf("err = %v, want ErrUnavailable", err)
	}
}

func TestSubjectWithoutAStreamIsAPlainFailure(t *testing.T) {
	f := newFixture(t)
	d := natsdeliver.New(f.js, natsdeliver.WithPublishTimeout(2*time.Second))

	err := d.Deliver(context.Background(), relevo.Delivery{ID: "e", Topic: "nostream.x", Payload: []byte(`{}`)})
	if err == nil {
		t.Fatal("expected an error when no stream captures the subject")
	}
	if errors.Is(err, relevo.ErrUnavailable) || errors.Is(err, relevo.ErrPermanent) {
		t.Fatalf("err = %v: a missing stream is a retryable config error, not unavailable/permanent", err)
	}
}

func TestPayloadOverTheServerLimitIsPermanent(t *testing.T) {
	f := newFixture(t)
	d := natsdeliver.New(f.js)
	big := make([]byte, 2<<20) // the server default max_payload is 1 MB

	err := d.Deliver(context.Background(), relevo.Delivery{ID: "e", Topic: f.subject, Payload: big})
	if !errors.Is(err, relevo.ErrPermanent) {
		t.Fatalf("err = %v, want ErrPermanent", err)
	}
	if n := f.msgCount(t); n != 0 {
		t.Fatalf("an oversized event reached the stream (%d messages)", n)
	}
}
