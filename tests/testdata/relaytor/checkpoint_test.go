package relaytor

import (
	"context"
	"io"
	"net"
	"path/filepath"
	"testing"
	"time"
)

func TestCheckpointRestoresUnreadBytesAndDuplicateSuppression(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	path := filepath.Join(t.TempDir(), "state.json")
	sender := newSession(ctx, "bob")
	receiver := newSession(ctx, "alice")
	defer sender.cancel()
	if err := receiver.openCheckpoint(path, "private-invite", "bob", false); err != nil {
		t.Fatal(err)
	}
	left, right := net.Pipe()
	sender.addPath(left, true)
	receiver.addPath(right, false)
	if _, err := sender.Write([]byte("hello")); err != nil {
		t.Fatal(err)
	}
	first := make([]byte, 2)
	if _, err := io.ReadFull(receiver, first); err != nil {
		t.Fatal(err)
	}
	if err := receiver.Suspend(); err != nil {
		t.Fatal(err)
	}
	restored := newSession(ctx, "alice")
	defer restored.cancel()
	if err := restored.openCheckpoint(path, "private-invite", "bob", true); err != nil {
		t.Fatal(err)
	}
	data := make([]byte, 3)
	if _, err := io.ReadFull(restored, data); err != nil || string(data) != "llo" {
		t.Fatalf("%q %v", data, err)
	}
	if restored.received != 1 {
		t.Fatal("lost duplicate suppression state")
	}
	competing := newSession(ctx, "alice")
	defer competing.cancel()
	if err := competing.openCheckpoint(path, "private-invite", "bob", true); err == nil {
		t.Fatal("checkpoint opened twice")
	}
}
func TestCheckpointRestoresUnacknowledgedWindow(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	path := filepath.Join(t.TempDir(), "state.json")
	sender := newSession(ctx, "bob")
	if err := sender.openCheckpoint(path, "invite", "alice", false); err != nil {
		t.Fatal(err)
	}
	sender.mu.Lock()
	sender.sent = 1
	sender.pending = []sessionFrame{{Kind: "data", Sequence: 1, Data: []byte("pending")}}
	err := sender.saveLocked()
	sender.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	if err = sender.Suspend(); err != nil {
		t.Fatal(err)
	}
	restored := newSession(ctx, "bob")
	defer restored.cancel()
	if err = restored.openCheckpoint(path, "invite", "alice", true); err != nil {
		t.Fatal(err)
	}
	receiver := newSession(ctx, "alice")
	defer receiver.cancel()
	left, right := net.Pipe()
	restored.addPath(left, true)
	receiver.addPath(right, false)
	if err = restored.deliverPending(); err != nil {
		t.Fatal(err)
	}
	data := make([]byte, 7)
	if _, err = io.ReadFull(receiver, data); err != nil || string(data) != "pending" {
		t.Fatalf("%q %v", data, err)
	}
}

func TestGracefulCloseAllowsDrainingCheckpointedBytes(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	path := filepath.Join(t.TempDir(), "state.json")
	sender, receiver := newSession(ctx, "bob"), newSession(ctx, "alice")
	if err := receiver.openCheckpoint(path, "invite", "bob", false); err != nil {
		t.Fatal(err)
	}
	left, right := net.Pipe()
	sender.addPath(left, true)
	receiver.addPath(right, false)
	if _, err := sender.Write([]byte("line\ntrailing")); err != nil {
		t.Fatal(err)
	}
	if err := sender.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-receiver.stopped:
	case <-ctx.Done():
		t.Fatal("receiver did not close")
	}
	if err := receiver.ReadLine(64, func(line []byte) error {
		if string(line) != "line" {
			t.Fatalf("unexpected line %q", line)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	buffer := make([]byte, 8)
	if _, err := io.ReadFull(receiver, buffer); err != nil || string(buffer) != "trailing" {
		t.Fatalf("got %q, %v", buffer, err)
	}
	removed, err := RemoveClosedCheckpoint(path)
	if err != nil || !removed {
		t.Fatalf("finished checkpoint was not removed: %v", err)
	}
}

func TestRepeatedSuspendLeavesCheckpointResumable(t *testing.T) {
	path := filepath.Join(t.TempDir(), "session.json")
	session := newSession(context.Background(), "peer")
	if err := session.openCheckpoint(path, "invite", "local", false); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := session.Suspend(); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := readCheckpoint(path); err != nil {
		t.Fatal(err)
	}
}

func TestCloseIsIdempotentAfterCheckpointRelease(t *testing.T) {
	path := filepath.Join(t.TempDir(), "session.json")
	session := newSession(context.Background(), "peer")
	if err := session.openCheckpoint(path, "invite", "local", false); err != nil {
		t.Fatal(err)
	}
	if err := session.Close(); err != nil {
		t.Fatal(err)
	}
	<-session.stopped
	if err := session.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestClosingSuspendedSessionCannotClaimCheckpointWasClosed(t *testing.T) {
	path := filepath.Join(t.TempDir(), "session.json")
	session := newSession(context.Background(), "peer")
	if err := session.openCheckpoint(path, "invite", "local", false); err != nil {
		t.Fatal(err)
	}
	if err := session.Suspend(); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := session.Close(); err == nil {
			t.Fatal("Close reported that a released checkpoint was closed")
		}
	}
	if _, err := readCheckpoint(path); err != nil {
		t.Fatal(err)
	}
}
