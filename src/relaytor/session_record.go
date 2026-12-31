package relaytor

import (
	"bytes"
	"errors"
	"io"
	"net"
	"os"
	"time"
)

// ReadLine processes a newline-delimited record before committing its consumption.
// The handler must tolerate replay if the process stops before the commit.
func (session *Session) ReadLine(maximum int, handle func([]byte) error) error {
	if maximum < 1 || maximum > sessionChunkSize {
		return errors.New("invalid line size limit")
	}
	session.readMu.Lock()
	defer session.readMu.Unlock()
	for {
		session.mu.Lock()
		deadline := session.readDeadline
		if !deadline.IsZero() && !time.Now().Before(deadline) {
			session.mu.Unlock()
			return os.ErrDeadlineExceeded
		}
		line := make([]byte, 0, min(maximum, 256))
		appendChunk := func(chunk []byte) bool {
			limit := min(len(chunk), maximum-len(line))
			if end := bytes.IndexByte(chunk[:limit], '\n'); end >= 0 {
				line = append(line, chunk[:end+1]...)
				return true
			}
			line = append(line, chunk[:limit]...)
			return false
		}
		complete := appendChunk(session.readBuffer)
		for _, chunk := range session.incoming {
			if complete || len(line) == maximum {
				break
			}
			complete = appendChunk(chunk)
		}
		// An unfinished line can span more frames than the receive queue.
		// Consolidate its bytes without committing consumption, freeing slots
		// for the remaining frames while keeping the whole line replayable.
		if !complete && len(line) < maximum && len(session.incoming) > 0 {
			session.readBuffer = line
			clear(session.incoming)
			session.incoming = session.incoming[:0]
			session.signal()
		}
		var changed <-chan struct{}
		if !complete && len(line) < maximum {
			changed = session.waitChannel()
		}
		session.mu.Unlock()
		if complete {
			if err := handle(line[:len(line)-1]); err != nil {
				return err
			}
			session.mu.Lock()
			remaining := len(line)
			for remaining > 0 {
				if len(session.readBuffer) == 0 {
					session.dequeueIncoming()
				}
				consumed := min(remaining, len(session.readBuffer))
				session.consumeReadBuffer(consumed)
				remaining -= consumed
			}
			err := session.saveReadLocked()
			session.signal()
			session.mu.Unlock()
			if err != nil {
				session.fail(err)
			}
			return err
		}
		if len(line) == maximum {
			return errors.New("line exceeds session record limit")
		}
		timer, stop := deadlineChannel(deadline)
		select {
		case <-changed:
		case <-timer:
			stop()
			return os.ErrDeadlineExceeded
		case <-session.ctx.Done():
			stop()
			session.mu.Lock()
			terminal := session.terminal
			session.mu.Unlock()
			if len(line) > 0 && (terminal == nil || errors.Is(terminal, io.EOF)) {
				return io.ErrUnexpectedEOF
			}
			if terminal != nil {
				return terminal
			}
			return net.ErrClosed
		}
		stop()
	}
}
