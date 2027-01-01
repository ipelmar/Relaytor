package relaytor

import (
	"context"
	"net"
	"os"
	"slices"
	"sync"
	"time"
)

const sessionChunkSize = 16 << 10
const sessionPathCount = 3

// Session provides an ordered byte stream over independently replaceable,
// authenticated circuits. Acknowledgements and duplicate suppression survive
// route failure while both endpoint processes remain alive.
type Session struct {
	preferredPath *sessionPath
	PeerID        ContactID
	ctx           context.Context
	cancel        context.CancelFunc
	mu            sync.Mutex
	changed       chan struct{}
	stateChanged  chan struct{}
	paths         map[*sessionPath]bool
	incoming      [][]byte
	options       SessionOptions
	events        chan ConnectionState
	eventsClosed  bool
	stopped       chan struct{}
	lastState     ConnectionState
	ready         bool
	checkpoint    *sessionCheckpoint
	pending       []sessionFrame
	readMu        sync.Mutex
	writeMu       sync.Mutex
	receiveMu     sync.Mutex
	readBuffer    []byte
	received      uint64
	sent          uint64
	acknowledged  uint64
	readDeadline  time.Time
	writeDeadline time.Time
	terminal      error
	lastConnected time.Time
}

func newSession(parent context.Context, peer ContactID) *Session {
	ctx, cancel := context.WithCancel(parent)
	session := &Session{PeerID: peer, ctx: ctx, cancel: cancel, paths: make(map[*sessionPath]bool), events: make(chan ConnectionState, 1), stopped: make(chan struct{}), lastConnected: time.Now()}
	session.options, _ = normalizeOptions(SessionOptions{})
	session.publishStateLocked()
	context.AfterFunc(ctx, func() {
		session.mu.Lock()
		session.signalState()
		session.eventsClosed = true
		close(session.events)
		if session.checkpoint != nil {
			session.checkpoint.release()
		}
		session.mu.Unlock()
		close(session.stopped)
	})
	return session
}

// Both helpers are called with session.mu held.
func (session *Session) waitChannel() <-chan struct{} {
	if session.changed == nil {
		session.changed = make(chan struct{})
	}
	return session.changed
}

func (session *Session) signal() {
	if session.changed != nil {
		close(session.changed)
		session.changed = nil
	}
}

func (session *Session) waitStateChannel() <-chan struct{} {
	if session.stateChanged == nil {
		session.stateChanged = make(chan struct{})
	}
	return session.stateChanged
}

func (session *Session) signalState() {
	session.signal()
	if session.stateChanged != nil {
		close(session.stateChanged)
		session.stateChanged = nil
	}
	session.publishStateLocked()
}

func (session *Session) dequeueIncoming() {
	session.readBuffer = session.incoming[0]
	session.incoming = slices.Delete(session.incoming, 0, 1)
}
func (session *Session) fail(err error) {
	session.mu.Lock()
	if session.terminal == nil {
		session.terminal = err
	}
	session.signalState()
	session.mu.Unlock()
	session.cancel()
}
func (session *Session) addPath(connection net.Conn, outbound bool) *sessionPath {
	queuedFrames := 8
	if outbound {
		queuedFrames = 2*session.options.SendWindow + 8
	}
	path := &sessionPath{acknowledgementReady: make(chan struct{}, 1), connection: connection, session: session, outbound: outbound, writes: make(chan sessionFrame, queuedFrames), done: make(chan struct{})}
	session.mu.Lock()
	session.paths[path] = outbound
	session.lastConnected = time.Now()
	session.signalState()
	session.mu.Unlock()
	go path.run()
	return path
}
func (session *Session) consumeReadBuffer(size int) {
	if size == len(session.readBuffer) {
		session.readBuffer = nil
	} else {
		session.readBuffer = session.readBuffer[size:]
	}
}

func deadlineChannel(deadline time.Time) (<-chan time.Time, func()) {
	if deadline.IsZero() {
		return nil, func() {}
	}
	timer := time.NewTimer(time.Until(deadline))
	return timer.C, func() { timer.Stop() }
}
func (session *Session) Read(output []byte) (int, error) {
	if len(output) == 0 {
		return 0, nil
	}
	session.readMu.Lock()
	defer session.readMu.Unlock()
	for {
		session.mu.Lock()
		deadline := session.readDeadline
		if !deadline.IsZero() && !time.Now().Before(deadline) {
			session.mu.Unlock()
			return 0, os.ErrDeadlineExceeded
		}
		if len(session.readBuffer) == 0 && len(session.incoming) > 0 {
			session.dequeueIncoming()
		}
		if len(session.readBuffer) > 0 {
			n := copy(output, session.readBuffer)
			session.consumeReadBuffer(n)
			err := session.saveReadLocked()
			session.signal()
			session.mu.Unlock()
			if err != nil {
				session.fail(err)
				return 0, err
			}
			return n, nil
		}
		changed := session.waitChannel()
		session.mu.Unlock()
		timer, stop := deadlineChannel(deadline)
		select {
		case <-changed:
		case <-timer:
			stop()
			return 0, os.ErrDeadlineExceeded
		case <-session.ctx.Done():
			stop()
			session.mu.Lock()
			terminal := session.terminal
			session.mu.Unlock()
			if terminal != nil {
				return 0, terminal
			}
			return 0, net.ErrClosed
		}
		stop()
	}
}
func (session *Session) Write(input []byte) (int, error) {
	session.writeMu.Lock()
	defer session.writeMu.Unlock()
	// A restored window must drain before accepting new bytes.
	if err := session.deliverPending(); err != nil {
		session.fail(err)
		return 0, err
	}
	n, err := session.deliverInput(input)
	if err != nil {
		session.fail(err)
	}
	return n, err
}

func (session *Session) deliverPending() error { _, err := session.deliverInput(nil); return err }

func (session *Session) deliverInput(input []byte) (written int, result error) {
	session.mu.Lock()
	firstSequence := session.sent + 1
	session.mu.Unlock()
	accepted := 0
	defer func() {
		session.mu.Lock()
		ack := session.acknowledged
		session.mu.Unlock()
		if ack >= firstSequence {
			written = min(len(input), int(ack-firstSequence+1)*sessionChunkSize)
		}
	}()
	var retry *time.Timer
	defer func() {
		if retry != nil {
			retry.Stop()
		}
	}()
	var previous *sessionPath
	var highestQueued uint64
	var previousAcknowledged uint64
	resend := true
	for {
		session.mu.Lock()
		if session.terminal != nil {
			err := session.terminal
			session.mu.Unlock()
			return 0, err
		}
		if session.ctx.Err() != nil {
			session.mu.Unlock()
			return 0, net.ErrClosed
		}
		if !session.writeDeadline.IsZero() && !time.Now().Before(session.writeDeadline) {
			session.mu.Unlock()
			return 0, os.ErrDeadlineExceeded
		}
		previousAccepted := accepted
		for accepted < len(input) && len(session.pending) < session.activeSendWindow() {
			n := min(sessionChunkSize, len(input)-accepted)
			session.sent++
			session.pending = append(session.pending, sessionFrame{Kind: "data", Sequence: session.sent, Data: append([]byte(nil), input[accepted:accepted+n]...)})
			accepted += n
		}
		if accepted != previousAccepted {
			if err := session.saveLocked(); err != nil {
				session.mu.Unlock()
				return 0, err
			}
		}
		if len(session.pending) == 0 && accepted == len(input) {
			session.mu.Unlock()
			return len(input), nil
		}
		if retry == nil {
			retry = time.NewTimer(session.options.Recovery.RetransmitInterval)
		}
		deadline, changed := session.writeDeadline, session.waitChannel()
		selected := session.preferredPath
		if selected == nil || !session.paths[selected] {
			selected = nil
			for path, outbound := range session.paths {
				if outbound {
					selected = path
					break
				}
			}
			session.preferredPath = selected
		}
		if !deadline.IsZero() && !time.Now().Before(deadline) {
			session.mu.Unlock()
			return 0, os.ErrDeadlineExceeded
		}
		if selected != nil {
			retransmission := (resend || selected != previous) && highestQueued > 0
			restartTimer := resend || selected != previous || previousAcknowledged != session.acknowledged
			if retransmission {
				highestQueued = 0
				selected.probeSequence = 0
			}
			for _, frame := range session.pending {
				if frame.Sequence <= highestQueued {
					continue
				}
				if !selected.enqueue(frame) {
					break
				}
				highestQueued = frame.Sequence
				if !retransmission && selected.probeSequence == 0 {
					selected.probeSequence = frame.Sequence
					selected.probeStarted = time.Now()
				}
			}
			if restartTimer {
				retry.Reset(selected.retransmitDelay())
			}
			previousAcknowledged = session.acknowledged
			previous = selected
			resend = false
		}
		session.mu.Unlock()
		timer, stop := deadlineChannel(deadline)
		select {
		case <-changed:
		case <-retry.C:
			session.mu.Lock()
			if previous != nil {
				previous.retryBackoff = min(previous.retryBackoff+1, 5)
				previous.reduceSendWindow()
				// A live TCP path can still stall. Try a prepared alternative without
				// waiting for the much longer heartbeat timeout to destroy this path.
				for candidate, outbound := range session.paths {
					if outbound && candidate != previous {
						session.preferredPath = candidate
						break
					}
				}
			}
			session.mu.Unlock()
			resend = true
		case <-timer:
			stop()
			return 0, os.ErrDeadlineExceeded
		case <-session.ctx.Done():
			stop()
			session.mu.Lock()
			err := session.terminal
			session.mu.Unlock()
			if err != nil {
				return 0, err
			}
			return 0, net.ErrClosed
		}
		stop()
	}
}

// Close ends the logical session and marks its checkpoint non-resumable.
// Use Suspend to preserve an opt-in checkpoint for restart.
func (session *Session) Close() error {
	session.mu.Lock()
	if checkpoint := session.checkpoint; checkpoint != nil {
		if checkpoint.released {
			closed := checkpoint.closed
			session.mu.Unlock()
			if closed {
				return nil
			}
			return net.ErrClosed
		}
		wasClosed := checkpoint.closed
		checkpoint.closed = true
		if err := session.saveLocked(); err != nil {
			checkpoint.closed = wasClosed
			session.mu.Unlock()
			session.fail(err)
			return err
		}
	}
	for path := range session.paths {
		path.enqueue(sessionFrame{Kind: "close"})
	}
	session.mu.Unlock()
	// Give queued close frames a bounded chance to leave before tearing down.
	timer := time.NewTimer(time.Second)
	select {
	case <-timer.C:
	case <-session.ctx.Done():
	}
	timer.Stop()
	session.fail(net.ErrClosed)
	return nil
}

type contactAddress string

func (contactAddress) Network() string        { return "relaytor" }
func (address contactAddress) String() string { return string(address) }
func (session *Session) LocalAddr() net.Addr  { return contactAddress("local") }
func (session *Session) RemoteAddr() net.Addr { return contactAddress(session.PeerID) }
func (session *Session) SetDeadline(deadline time.Time) error {
	session.mu.Lock()
	session.readDeadline = deadline
	session.writeDeadline = deadline
	session.signal()
	session.mu.Unlock()
	return nil
}
func (session *Session) SetReadDeadline(deadline time.Time) error {
	session.mu.Lock()
	session.readDeadline = deadline
	session.signal()
	session.mu.Unlock()
	return nil
}
func (session *Session) SetWriteDeadline(deadline time.Time) error {
	session.mu.Lock()
	session.writeDeadline = deadline
	session.signal()
	session.mu.Unlock()
	return nil
}

var _ net.Conn = (*Session)(nil)
