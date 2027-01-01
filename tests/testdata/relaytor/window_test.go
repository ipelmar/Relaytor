package relaytor

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"os"
	"testing"
	"time"
)

func TestWindowSendsMultipleFramesBeforeAcknowledgement(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	session := newSession(ctx, "peer")
	defer session.cancel()
	left, right := net.Pipe()
	defer right.Close()
	session.addPath(left, true)
	received := make(chan error, 1)
	go func() {
		for sequence := uint64(1); sequence <= 4; sequence++ {
			var frame sessionFrame
			if err := readCircuitFrame(right, &frame); err != nil {
				received <- err
				return
			}
			if frame.Sequence != sequence {
				t.Errorf("sequence %d", frame.Sequence)
			}
		}
		received <- writeSessionFrame(right, sessionFrame{Kind: "ack", Sequence: 4})
	}()
	if n, err := session.Write(bytes.Repeat([]byte{7}, 4*sessionChunkSize)); err != nil || n != 4*sessionChunkSize {
		t.Fatalf("%d %v", n, err)
	}
	if err := <-received; err != nil {
		t.Fatal(err)
	}
}
func TestStateEventsDoNotBlockAndClose(t *testing.T) {
	session := newSession(context.Background(), "peer")
	session.mu.Lock()
	session.ready = true
	session.signal()
	session.mu.Unlock()
	if state := session.State(); state.State != "recovering" {
		t.Fatal(state)
	}
	session.cancel()
	select {
	case <-session.stopped:
	case <-time.After(time.Second):
		t.Fatal("state listener blocked cancellation")
	}
	last := ConnectionState{}
	for state := range session.Events() {
		last = state
	}
	if last.State != "closed" {
		t.Fatal(last)
	}
}
func TestRecoveryOptionsRejectInvalidValues(t *testing.T) {
	for _, options := range []SessionOptions{{SendWindow: 65}, {Recovery: RecoveryOptions{SetupTimeout: -time.Second}}, {Recovery: RecoveryOptions{HeartbeatInterval: time.Minute, PathTimeout: time.Second}}} {
		if _, err := normalizeOptions(options); err == nil {
			t.Fatal("accepted invalid options")
		}
	}
}

func TestWriteReportsAcknowledgedPrefixWhenWindowTimesOut(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	sender := newSession(ctx, "peer")
	defer sender.cancel()
	outbound, remote := net.Pipe()
	defer remote.Close()
	sender.addPath(outbound, true)
	readResult := make(chan error, 1)
	go func() {
		var frame sessionFrame
		if err := readCircuitFrame(remote, &frame); err != nil {
			readResult <- err
			return
		}
		readResult <- writeSessionFrame(remote, sessionFrame{Kind: "ack", Sequence: frame.Sequence})
	}()
	result := make(chan struct {
		n   int
		err error
	}, 1)
	go func() {
		n, err := sender.Write(bytes.Repeat([]byte{1}, 2*sessionChunkSize))
		result <- struct {
			n   int
			err error
		}{n, err}
	}()
	if err := <-readResult; err != nil {
		t.Fatal(err)
	}
	for {
		sender.mu.Lock()
		ack := sender.acknowledged
		sender.mu.Unlock()
		if ack == 1 {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal("acknowledgement was not processed")
		case <-time.After(time.Millisecond):
		}
	}
	_ = sender.SetWriteDeadline(time.Now().Add(-time.Second))
	got := <-result
	if got.n != sessionChunkSize || !errors.Is(got.err, os.ErrDeadlineExceeded) {
		t.Fatalf("Write returned %d, %v", got.n, got.err)
	}
}

func TestRecoveryHonorsSubsecondTimeout(t *testing.T) {
	session := newSession(context.Background(), "peer")
	defer session.cancel()
	session.options.Recovery.RecoveryTimeout = 20 * time.Millisecond
	go session.monitorAvailability()
	select {
	case <-session.stopped:
		if state := session.State(); state.Error != "Relaytor recovery timed out" {
			t.Fatal(state)
		}
	case <-time.After(700 * time.Millisecond):
		t.Fatal("recovery exceeded its configured timeout")
	}
}

func TestBlockedWriteReportsPeerTermination(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	session := newSession(ctx, "peer")
	result := make(chan error, 1)
	go func() { _, err := session.Write([]byte("pending")); result <- err }()
	for {
		session.mu.Lock()
		pending := len(session.pending)
		session.mu.Unlock()
		if pending > 0 {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal("write did not start")
		case <-time.After(time.Millisecond):
		}
	}
	session.fail(io.EOF)
	if err := <-result; !errors.Is(err, io.EOF) {
		t.Fatalf("got %v", err)
	}
}

func TestWindowRefillsBeforeWholeBatchAcknowledged(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	sender := newSession(ctx, "peer")
	defer sender.cancel()
	sender.options.SendWindow = 2
	left, right := net.Pipe()
	defer right.Close()
	sender.addPath(left, true)
	result := make(chan error, 1)
	go func() {
		for seq := uint64(1); seq <= 3; seq++ {
			var frame sessionFrame
			if err := readCircuitFrame(right, &frame); err != nil {
				result <- err
				return
			}
			if frame.Sequence != seq {
				result <- errors.New("unexpected sequence")
				return
			}
			if seq == 2 {
				if err := writeSessionFrame(right, sessionFrame{Kind: "ack", Sequence: 1}); err != nil {
					result <- err
					return
				}
			}
		}
		result <- writeSessionFrame(right, sessionFrame{Kind: "ack", Sequence: 3})
	}()
	if n, err := sender.Write(bytes.Repeat([]byte{1}, 3*sessionChunkSize)); err != nil || n != 3*sessionChunkSize {
		t.Fatalf("write %d %v", n, err)
	}
	if err := <-result; err != nil {
		t.Fatal(err)
	}
}

func TestRetransmissionTimingAdaptsAndBounds(t *testing.T) {
	session := newSession(context.Background(), "peer")
	defer session.cancel()
	path := &sessionPath{session: session}
	if path.retransmitDelay() != time.Second {
		t.Fatal("incorrect initial timeout")
	}
	path.observeRTT(100 * time.Millisecond)
	if path.retransmitDelay() != 300*time.Millisecond {
		t.Fatal(path.retransmitDelay())
	}
	path.retryBackoff = 2
	if path.retransmitDelay() != 1200*time.Millisecond {
		t.Fatal(path.retransmitDelay())
	}
	path.observeRTT(time.Hour)
	if path.retransmitDelay() != 30*time.Second {
		t.Fatal("timeout unbounded")
	}
}
