package relevo_test

import (
	"context"
	"encoding/json"
	"io"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	tcnats "github.com/testcontainers/testcontainers-go/modules/nats"

	"github.com/Ranta2025/relevo"
	"github.com/Ranta2025/relevo/natsdeliver"
)

// tcpProxy sits between the NATS client and the broker so a test can cut and restore the link
// on a stable address (a container restart would change the mapped port).
type tcpProxy struct {
	target string
	addr   string
	mu     sync.Mutex
	ln     net.Listener
	conns  []net.Conn
}

func newTCPProxy(t *testing.T, target string) *tcpProxy {
	t.Helper()
	p := &tcpProxy{target: target}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	p.ln, p.addr = ln, ln.Addr().String()
	go p.serve(ln)
	t.Cleanup(p.Down)
	return p
}

func (p *tcpProxy) serve(ln net.Listener) {
	for {
		c, err := ln.Accept()
		if err != nil {
			return
		}
		up, err := net.Dial("tcp", p.target)
		if err != nil {
			_ = c.Close()
			continue
		}
		p.mu.Lock()
		p.conns = append(p.conns, c, up)
		p.mu.Unlock()
		go func() { _, _ = io.Copy(up, c); _ = up.Close() }()
		go func() { _, _ = io.Copy(c, up); _ = c.Close() }()
	}
}

// Down refuses new connections and drops the live ones.
func (p *tcpProxy) Down() {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.ln != nil {
		_ = p.ln.Close()
		p.ln = nil
	}
	for _, c := range p.conns {
		_ = c.Close()
	}
	p.conns = nil
}

// Up listens again on the same address.
func (p *tcpProxy) Up(t *testing.T) {
	t.Helper()
	var ln net.Listener
	var err error
	for i := 0; i < 40; i++ {
		if ln, err = net.Listen("tcp", p.addr); err == nil {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if err != nil {
		t.Fatalf("proxy up: %v", err)
	}
	p.mu.Lock()
	p.ln = ln
	p.mu.Unlock()
	go p.serve(ln)
}

type natsEnv struct {
	nc     *nats.Conn // through the proxy: what the Deliverer uses
	js     jetstream.JetStream
	stream jetstream.Stream // admin handle on a direct connection, for assertions
	proxy  *tcpProxy
}

// startNATS runs a JetStream broker and connects through a cuttable proxy.
func startNATS(t *testing.T) *natsEnv {
	t.Helper()
	ctx := context.Background()
	ctr, err := tcnats.Run(ctx, "nats:2.10-alpine")
	if err != nil {
		t.Fatalf("start nats: %v", err)
	}
	t.Cleanup(func() { _ = ctr.Terminate(context.Background()) })
	url, err := ctr.ConnectionString(ctx)
	if err != nil {
		t.Fatal(err)
	}
	target := url[len("nats://"):]
	proxy := newTCPProxy(t, target)

	nc, err := nats.Connect("nats://"+proxy.addr, nats.MaxReconnects(-1), nats.ReconnectWait(100*time.Millisecond))
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(nc.Close)
	js, err := jetstream.New(nc)
	if err != nil {
		t.Fatal(err)
	}
	// Assertions must not depend on the link the test cuts: use a direct connection.
	adminNC, err := nats.Connect(url)
	if err != nil {
		t.Fatalf("admin connect: %v", err)
	}
	t.Cleanup(adminNC.Close)
	admin, err := jetstream.New(adminNC)
	if err != nil {
		t.Fatal(err)
	}
	st, err := admin.CreateStream(ctx, jetstream.StreamConfig{Name: "E2E", Subjects: []string{"e2e.>"}, Duplicates: time.Minute})
	if err != nil {
		t.Fatalf("create stream: %v", err)
	}
	return &natsEnv{nc: nc, js: js, stream: st, proxy: proxy}
}

func (e *natsEnv) msgs(t *testing.T) uint64 {
	t.Helper()
	info, err := e.stream.Info(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	return info.State.Msgs
}

func publishTopic(t *testing.T, topic string, n int) {
	t.Helper()
	for i := 0; i < n; i++ {
		if _, err := publishIn(t, relevo.Event{Topic: topic, Payload: json.RawMessage(`{}`)}, true); err != nil {
			t.Fatal(err)
		}
	}
}

func countWhere(t *testing.T, where string) int {
	t.Helper()
	var n int
	if err := testPool.QueryRow(context.Background(), `SELECT count(*) FROM relevo_outbox WHERE `+where).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

// The broker goes away: events must wait, losing nothing and spending no attempts; when it comes
// back they are delivered.
func TestNATSBrokerDownKeepsEventsAndSpendsNoAttempts(t *testing.T) {
	freshTable(t)
	env := startNATS(t)
	publishTopic(t, "e2e.order", 3)
	r := newRelay(t, natsdeliver.New(env.js, natsdeliver.WithPublishTimeout(500*time.Millisecond)), relevo.WithBatchSize(3))

	env.proxy.Down()
	time.Sleep(200 * time.Millisecond)
	if n := runOnce(t, r); n != 0 {
		t.Fatalf("delivered %d events while the broker was down", n)
	}
	if got := countWhere(t, `status = 'PENDING' AND attempts = 0`); got != 3 {
		t.Fatalf("%d of 3 events kept PENDING with attempts 0; an outage must not spend attempts", got)
	}
	if n := env.msgs(t); n != 0 {
		t.Fatalf("stream has %d messages", n)
	}

	env.proxy.Up(t)
	waitFor(t, "client reconnected", func() bool { return env.nc.IsConnected() })
	makeDue(t)
	if n := runOnce(t, r); n != 3 {
		t.Fatalf("delivered %d after the broker came back, want 3", n)
	}
	if n := env.msgs(t); n != 3 {
		t.Fatalf("stream has %d messages, want 3", n)
	}
	if got := countWhere(t, `status = 'SENT'`); got != 3 {
		t.Fatalf("SENT = %d, want 3", got)
	}
}

// The event reaches the broker but the SENT write fails: the relay redelivers after the lease and
// JetStream's Nats-Msg-Id dedup keeps a single message in the stream.
func TestNATSRedeliveryAfterLostConfirmationStoresOneMessage(t *testing.T) {
	freshTable(t)
	env := startNATS(t)
	ctx := context.Background()
	publishTopic(t, "e2e.order", 1)

	if _, err := testPool.Exec(ctx, `
		CREATE OR REPLACE FUNCTION relevo_test_block_sent() RETURNS trigger AS $$
		BEGIN RAISE EXCEPTION 'simulated write failure'; END $$ LANGUAGE plpgsql;
		CREATE TRIGGER relevo_test_block BEFORE UPDATE ON relevo_outbox
		  FOR EACH ROW WHEN (NEW.status = 'SENT') EXECUTE FUNCTION relevo_test_block_sent();`); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _, _ = testPool.Exec(ctx, `DROP TRIGGER IF EXISTS relevo_test_block ON relevo_outbox`) })

	r := newRelay(t, natsdeliver.New(env.js))
	runOnce(t, r)
	if n := env.msgs(t); n != 1 {
		t.Fatalf("first delivery: stream has %d messages, want 1", n)
	}
	if got := countWhere(t, `status = 'PENDING' AND attempts = 1`); got != 1 {
		t.Fatalf("the event must stay PENDING under its lease after the failed confirmation")
	}

	if _, err := testPool.Exec(ctx, `DROP TRIGGER relevo_test_block ON relevo_outbox`); err != nil {
		t.Fatal(err)
	}
	makeDue(t)
	runOnce(t, r)
	if n := env.msgs(t); n != 1 {
		t.Fatalf("after the redelivery the stream has %d messages, want exactly 1 (dedup)", n)
	}
	if got := countWhere(t, `status = 'SENT'`); got != 1 {
		t.Fatalf("event not SENT after the redelivery")
	}
}
