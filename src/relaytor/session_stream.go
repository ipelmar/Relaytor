package relaytor

import (
	"context"
	"net"
	"os"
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
	paths         map[*sessionPath]bool
	incoming      chan []byte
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
	session := &Session{PeerID: peer, ctx: ctx, cancel: cancel, changed: make(chan struct{}), paths: make(map[*sessionPath]bool), incoming: make(chan []byte, 64), lastConnected: time.Now()}
	context.AfterFunc(ctx, func() { session.mu.Lock(); session.signal(); session.mu.Unlock() })
	return session
}
func (session *Session) signal() { close(session.changed); session.changed = make(chan struct{}) }
func (session *Session) fail(err error) {
	session.mu.Lock()
	if session.terminal == nil {
		session.terminal = err
	}
	session.signal()
	session.mu.Unlock()
	session.cancel()
}
func (session *Session) addPath(connection net.Conn, outbound bool) *sessionPath {
	path := &sessionPath{connection: connection, session: session, outbound: outbound, writes: make(chan sessionFrame, 8), done: make(chan struct{})}
	session.mu.Lock()
	session.paths[path] = outbound
	session.lastConnected = time.Now()
	session.signal()
	session.mu.Unlock()
	go path.run()
	return path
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
	session.mu.Lock()
	expired := !session.readDeadline.IsZero() && !time.Now().Before(session.readDeadline)
	session.mu.Unlock()
	if expired {
		return 0, os.ErrDeadlineExceeded
	}
	for len(session.readBuffer) == 0 {
		select {
		case session.readBuffer = <-session.incoming:
			continue
		default:
		}
		session.mu.Lock()
		deadline, changed := session.readDeadline, session.changed
		session.mu.Unlock()
		if !deadline.IsZero() && !time.Now().Before(deadline) {
			return 0, os.ErrDeadlineExceeded
		}
		timer, stop := deadlineChannel(deadline)
		select {
		case session.readBuffer = <-session.incoming:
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
	n := copy(output, session.readBuffer)
	session.readBuffer = session.readBuffer[n:]
	return n, nil
}
func (session *Session) Write(input []byte) (int, error) {
	session.writeMu.Lock()
	defer session.writeMu.Unlock()
	written := 0
	for len(input) > 0 {
		n := len(input)
		if n > sessionChunkSize {
			n = sessionChunkSize
		}
		session.mu.Lock()
		session.sent++
		sequence := session.sent
		session.mu.Unlock()
		frame := sessionFrame{Kind: "data", Sequence: sequence, Data: append([]byte(nil), input[:n]...)}
		if err := session.deliver(frame); err != nil {
			session.fail(err)
			return written, err
		}
		written += n
		input = input[n:]
	}
	return written, nil
}
func (session *Session) deliver(frame sessionFrame) error {
	retry := time.NewTicker(time.Second)
	defer retry.Stop()
	for {
		session.mu.Lock()
		if session.acknowledged >= frame.Sequence {
			session.mu.Unlock()
			return nil
		}
		deadline, changed := session.writeDeadline, session.changed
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

		session.mu.Unlock()
		if !deadline.IsZero() && !time.Now().Before(deadline) {
			return os.ErrDeadlineExceeded
		}
		if selected != nil {
			selected.enqueue(frame)
		}
		timer, stop := deadlineChannel(deadline)
		select {
		case <-changed:
		case <-retry.C:
		case <-timer:
			stop()
			return os.ErrDeadlineExceeded
		case <-session.ctx.Done():
			stop()
			return net.ErrClosed
		}
		stop()
	}
}

// Close ends the logical session. Process restarts cannot resume an in-memory
// session; callers establish a new session after a restart.
func (session *Session) Close() error {
	session.mu.Lock()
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
