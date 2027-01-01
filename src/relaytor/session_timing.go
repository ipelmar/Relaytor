package relaytor

import "time"

func (path *sessionPath) observeRTT(sample time.Duration) {
	if path.smoothedRTT == 0 {
		path.smoothedRTT = sample
		path.timeVariation = sample / 2
		return
	}
	difference := path.smoothedRTT - sample
	if difference < 0 {
		difference = -difference
	}
	path.timeVariation = (3*path.timeVariation + difference) / 4
	path.smoothedRTT = (7*path.smoothedRTT + sample) / 8
}

func (path *sessionPath) retransmitDelay() time.Duration {
	delay := path.session.options.Recovery.RetransmitInterval
	if path.smoothedRTT > 0 {
		delay = max(250*time.Millisecond, min(30*time.Second, path.smoothedRTT+4*path.timeVariation))
	}
	for i := 0; i < path.retryBackoff; i++ {
		delay = min(30*time.Second, delay*2)
	}
	return delay
}
