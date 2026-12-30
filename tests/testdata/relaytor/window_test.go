package relaytor

import (
	"bytes"
	"context"
	"net"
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
