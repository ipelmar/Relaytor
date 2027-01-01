package relaytor

import (
	"math/rand/v2"
	"time"
)

type routeRetryBackoff struct{ failures int }

func (backoff *routeRetryBackoff) next(base time.Duration, connected bool) time.Duration {
	if connected {
		backoff.failures = 0
	} else {
		backoff.failures = min(backoff.failures+1, 5)
	}
	// Never shorten a caller's deliberately long retry interval.
	ceiling := max(base, 15*time.Second)
	delay := base
	for attempt := 1; attempt < backoff.failures; attempt++ {
		delay = min(ceiling, delay*2)
	}
	// Equal jitter prevents synchronized retries without allowing busy loops.
	return delay/2 + time.Duration(rand.Int64N(int64(delay-delay/2)+1))
}
