package relevo

import "time"

// SetMigrateLockWait lets tests shorten the default wait for the migration lock.
func SetMigrateLockWait(d time.Duration) (restore func()) {
	old := migrateLockWait
	migrateLockWait = d
	return func() { migrateLockWait = old }
}

// ListenDelay and Jittered expose the reconnect schedule of the LISTEN connection to tests.
var (
	ListenDelay = listenDelay
	Jittered    = jittered
)

// ReconnectWait exposes the full wait (backoff, jitter, cap) used between listener reconnections.
var ReconnectWait = reconnectWait
