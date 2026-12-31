package relaytor

import (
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
	connection net.Conn
	session    *Session
	outbound   bool
	writes     chan sessionFrame
	done       chan struct{}
	once       sync.Once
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
			if err := writeSessionFrame(path.connection, frame); err != nil {
				return
			}
			if frame.Kind == "close-ack" {
				path.session.fail(io.EOF)
				return
			}
		}
	}()
	defer func() { path.close(); <-writerDone }()
	for {
		path.connection.SetReadDeadline(time.Now().Add(path.session.options.Recovery.PathTimeout))
		var frame sessionFrame
		if err := readCircuitFrame(path.connection, &frame); err != nil {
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
	encoded, err := json.Marshal(value)
	if err != nil {
		return err
	}
	packet := binary.BigEndian.AppendUint32(nil, uint32(len(encoded)))
	packet = append(packet, encoded...)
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
