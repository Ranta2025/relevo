package natsdeliver

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/Ranta2025/relevo"
)

func TestClassifyMapsEveryUnreachableConditionToUnavailable(t *testing.T) {
	for name, err := range map[string]error{
		"closed":             nats.ErrConnectionClosed,
		"draining":           nats.ErrConnectionDraining,
		"disconnected":       nats.ErrDisconnected,
		"reconnecting":       nats.ErrConnectionReconnecting, // buffering off: the client says so directly
		"reconnect buf full": nats.ErrReconnectBufExceeded,
		"no servers":         nats.ErrNoServers,
		"timeout":            nats.ErrTimeout,
		"context deadline":   context.DeadlineExceeded,
		"wrapped deadline":   fmt.Errorf("publish: %w", context.DeadlineExceeded),
	} {
		t.Run(name, func(t *testing.T) {
			if got := classify(err); !errors.Is(got, relevo.ErrUnavailable) {
				t.Fatalf("classify(%v) = %v, want ErrUnavailable", err, got)
			}
		})
	}
}

func TestClassifyKeepsPermanentAndPlainFailuresApart(t *testing.T) {
	if got := classify(nats.ErrMaxPayload); !errors.Is(got, relevo.ErrPermanent) || errors.Is(got, relevo.ErrUnavailable) {
		t.Fatalf("max payload -> %v, want permanent only", got)
	}
	if got := classify(nats.ErrBadSubject); !errors.Is(got, relevo.ErrPermanent) {
		t.Fatalf("bad subject -> %v, want permanent", got)
	}
	for _, err := range []error{jetstream.ErrNoStreamResponse, errors.New("something else")} {
		got := classify(err)
		if errors.Is(got, relevo.ErrUnavailable) || errors.Is(got, relevo.ErrPermanent) {
			t.Fatalf("classify(%v) = %v, want a plain retryable error", err, got)
		}
	}
}

// Review R4-001: a non-positive timeout would expire every publish at once, which classify reads
// as "unavailable": attempts refunded forever, delivery stalled with no error. Keep the default.
func TestNonPositivePublishTimeoutKeepsTheDefault(t *testing.T) {
	for _, d := range []time.Duration{0, -time.Second} {
		if got := New(nil, WithPublishTimeout(d)).timeout; got != 5*time.Second {
			t.Fatalf("WithPublishTimeout(%v) -> %v, want the 5s default", d, got)
		}
	}
	if got := New(nil, WithPublishTimeout(2*time.Second)).timeout; got != 2*time.Second {
		t.Fatalf("a positive timeout must be kept, got %v", got)
	}
}
