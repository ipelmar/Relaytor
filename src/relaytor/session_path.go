package relaytor

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"io"
	"net"
	"slices"
	"sync"
	"time"
)

type sessionFrame struct {
	Kind     string `json:"kind"`
	Sequence uint64 `json:"sequence,omitempty"`
	Data     []byte `json:"data,omitempty"`
}
type sessionPath struct {
	sendWindow         int
	acknowledgedCredit uint64
	// Timing fields are guarded by session.mu.
	probeSequence              uint64
	probeStarted               time.Time
	smoothedRTT, timeVariation time.Duration
	retryBackoff               int
	connection                 net.Conn
	session                    *Session
	outbound                   bool
	writes                     chan sessionFrame
	done                       chan struct{}
	once                       sync.Once
}

func (path *sessionPath) close() {
	path.once.Do(func() {
		close(path.done)
		path.connection.Close()
		path.session.mu.Lock()
		delete(path.session.paths, path)
		path.session.signalState()
		path.session.mu.Unlock()
	})
}
func (path *sessionPath) enqueue(frame sessionFrame) bool {
	select {
	case <-path.done:
		return false
	default:
	}
	select {
	case path.writes <- frame:
		return true
	default:
		return false
	}
}
func (path *sessionPath) run() {
	stop := context.AfterFunc(path.session.ctx, path.close)
	defer stop()
	defer path.close()
	writerDone := make(chan struct{})
	go func() {
		defer close(writerDone)
		defer path.close()
		var encoder sessionFrameEncoder
		ticker := time.NewTicker(path.session.options.Recovery.HeartbeatInterval)
		defer ticker.Stop()
		for {
			var frame sessionFrame
			select {
			case <-path.done:
				return
			case frame = <-path.writes:
			case <-ticker.C:
				frame = sessionFrame{Kind: "ping"}
			}
			path.connection.SetWriteDeadline(time.Now().Add(path.session.options.Recovery.PathTimeout))
			if err := encoder.write(path.connection, frame); err != nil {
				return
			}
			if frame.Kind == "close-ack" {
				path.session.fail(io.EOF)
				return
			}
		}
	}()
	defer func() { path.close(); <-writerDone }()
	var reader frameReader
	for {
		path.connection.SetReadDeadline(time.Now().Add(path.session.options.Recovery.PathTimeout))
		var frame sessionFrame
		if err := reader.read(path.connection, &frame); err != nil {
			return
		}
		if len(frame.Data) > sessionChunkSize {
			return
		}
		switch frame.Kind {
		case "ping":
			if !path.enqueue(sessionFrame{Kind: "pong"}) {
				return
			}
		case "pong":
		case "close":
			path.session.mu.Lock()
			if path.session.checkpoint != nil {
				path.session.checkpoint.closed = true
			}
			saveError := path.session.saveLocked()
			path.session.mu.Unlock()
			if saveError != nil {
				path.session.fail(saveError)
				return
			}
			if !path.enqueue(sessionFrame{Kind: "close-ack"}) {
				return
			}
		case "close-ack":
			path.session.fail(net.ErrClosed)
			return
		case "ack":
			if !path.outbound || len(frame.Data) != 0 {
				return
			}
			path.session.mu.Lock()
			if frame.Sequence > path.session.sent {
				path.session.mu.Unlock()
				return
			}
			if frame.Sequence > path.session.acknowledged {
				if path.probeSequence != 0 && frame.Sequence >= path.probeSequence {
					path.observeRTT(time.Since(path.probeStarted))
					path.probeSequence = 0
				}
				path.retryBackoff = 0
				path.advanceSendWindow(frame.Sequence - path.session.acknowledged)
				path.session.acknowledged = frame.Sequence
				consumed := 0
				for consumed < len(path.session.pending) && path.session.pending[consumed].Sequence <= frame.Sequence {
					consumed++
				}
				path.session.pending = slices.Delete(path.session.pending, 0, consumed)
				if err := path.session.saveLocked(); err != nil {
					path.session.terminal = err
					path.session.mu.Unlock()
					path.session.fail(err)
					return
				}
				path.session.signal()
			}
			path.session.mu.Unlock()
		case "data":
			if path.outbound || frame.Sequence == 0 || len(frame.Data) == 0 {
				return
			}
			if !path.receive(frame) {
				return
			}
		default:
			return
		}
	}
}
func (path *sessionPath) receive(frame sessionFrame) bool {
	session := path.session
	session.receiveMu.Lock()
	defer session.receiveMu.Unlock()
	for {
		session.mu.Lock()
		if frame.Sequence <= session.received || frame.Sequence > session.received+1 {
			acknowledged := session.received
			session.mu.Unlock()
			return path.enqueue(sessionFrame{Kind: "ack", Sequence: acknowledged})
		}
		if len(session.incoming) < 64 {
			session.incoming = append(session.incoming, frame.Data)
			session.received = frame.Sequence
			err := session.saveLocked()
			session.signal()
			acknowledged := session.received
			session.mu.Unlock()
			if err != nil {
				session.fail(err)
				return false
			}
			return path.enqueue(sessionFrame{Kind: "ack", Sequence: acknowledged})
		}
		changed := session.waitChannel()
		session.mu.Unlock()
		select {
		case <-changed:
		case <-session.ctx.Done():
			return false
		case <-path.done:
			return false
		}
	}
}
func writeSessionFrame(writer io.Writer, value sessionFrame) error {
	var encoder sessionFrameEncoder
	return encoder.write(writer, value)
}

type sessionFrameEncoder struct {
	buffer  bytes.Buffer
	encoder *json.Encoder
	value   sessionFrame
}

func (frame *sessionFrameEncoder) write(writer io.Writer, value sessionFrame) error {
	if frame.encoder == nil {
		frame.encoder = json.NewEncoder(&frame.buffer)
	}
	frame.buffer.Reset()
	var prefix [4]byte
	frame.buffer.Write(prefix[:])
	frame.value = value
	err := frame.encoder.Encode(&frame.value)
	frame.value = sessionFrame{}
	if err != nil {
		return err
	}
	packet := frame.buffer.Bytes()
	packet = packet[:len(packet)-1] // Preserve the existing wire encoding without the encoder's newline.
	binary.BigEndian.PutUint32(packet[:4], uint32(len(packet)-4))
	for len(packet) > 0 {
		n, err := writer.Write(packet)
		if err != nil {
			return err
		}
		if n == 0 {
			return io.ErrNoProgress
		}
		packet = packet[n:]
	}
	return nil
}
