package relaytor

import (
	"errors"
	"time"
)

type RecoveryOptions struct {
	SetupTimeout       time.Duration
	RecoveryTimeout    time.Duration
	RouteRetryInterval time.Duration
	RetransmitInterval time.Duration
	HeartbeatInterval  time.Duration
	PathTimeout        time.Duration
}

func normalizeOptions(options SessionOptions) (SessionOptions, error) {
	defaults := []time.Duration{3 * time.Minute, 90 * time.Second, time.Second, time.Second, 3 * time.Second, 12 * time.Second}
	fields := []*time.Duration{&options.Recovery.SetupTimeout, &options.Recovery.RecoveryTimeout, &options.Recovery.RouteRetryInterval, &options.Recovery.RetransmitInterval, &options.Recovery.HeartbeatInterval, &options.Recovery.PathTimeout}
	for i, field := range fields {
		if *field == 0 {
			*field = defaults[i]
		}
		if *field < time.Millisecond || *field > 24*time.Hour {
			return options, errors.New("recovery durations must be between 1ms and 24h")
		}
	}
	if options.Recovery.PathTimeout <= options.Recovery.HeartbeatInterval {
		return options, errors.New("path timeout must exceed heartbeat interval")
	}
	if options.SendWindow == 0 {
		options.SendWindow = 16
	}
	if options.SendWindow < 1 || options.SendWindow > 64 {
		return options, errors.New("send window must be between 1 and 64 frames")
	}
	if options.PathsPerDirection == 0 {
		options.PathsPerDirection = sessionPathCount
	}
	if options.PathsPerDirection < 1 || options.PathsPerDirection > sessionPathCount {
		return options, errors.New("paths per direction must be between 1 and 3")
	}
	if options.MinimumPathsPerDirection == 0 {
		options.MinimumPathsPerDirection = options.PathsPerDirection
	}
	if options.MinimumPathsPerDirection < 1 || options.MinimumPathsPerDirection > options.PathsPerDirection {
		return options, errors.New("minimum paths per direction must be between 1 and the maintained path count")
	}
	return options, nil
}

type ConnectionState struct {
	State    string
	Incoming int
	Outgoing int
	Error    string
}

// Events reports the latest state without blocking session I/O. Slow consumers
// may miss intermediate transitions; State returns the current snapshot.
func (session *Session) Events() <-chan ConnectionState { return session.events }
func (session *Session) State() ConnectionState {
	session.mu.Lock()
	defer session.mu.Unlock()
	return session.stateLocked()
}
func (session *Session) stateLocked() ConnectionState {
	state := ConnectionState{State: "connecting"}
	for _, out := range session.paths {
		if out {
			state.Outgoing++
		} else {
			state.Incoming++
		}
	}
	if session.ctx.Err() != nil || session.terminal != nil {
		state.State = "closed"
		if session.terminal != nil {
			state.Error = session.terminal.Error()
		}
		return state
	}
	if state.Outgoing >= session.options.PathsPerDirection && state.Incoming >= session.options.PathsPerDirection {
		state.State = "connected"
	} else if state.Outgoing > 0 && state.Incoming > 0 {
		state.State = "degraded"
	} else if session.ready {
		state.State = "recovering"
	}
	return state
}
func (session *Session) publishStateLocked() {
	if session.eventsClosed {
		return
	}
	state := session.stateLocked()
	if state == session.lastState {
		return
	}
	session.lastState = state
	select {
	case <-session.events:
	default:
	}
	session.events <- state
}
