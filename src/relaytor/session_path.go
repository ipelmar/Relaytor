package relaytor

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"io"
	"net"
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
		path.session.signal()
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
		ticker := time.NewTicker(3 * time.Second)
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
			path.connection.SetWriteDeadline(time.Now().Add(3 * time.Second))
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
		path.connection.SetReadDeadline(time.Now().Add(12 * time.Second))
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
	if frame.Sequence > session.received+1 {
		return false
	}
	if frame.Sequence == session.received+1 {
		select {
		case session.incoming <- frame.Data:
			session.received = frame.Sequence
		case <-session.ctx.Done():
			return false
		case <-path.done:
			return false
		}
	}
	return path.enqueue(sessionFrame{Kind: "ack", Sequence: session.received})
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
