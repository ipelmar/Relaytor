package relaytor

import (
	"context"
	"errors"
	"net"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestReadLineReplaysUncommittedRecordAfterResume(t *testing.T) {
	path := filepath.Join(t.TempDir(), "call.json")
	first := newSession(context.Background(), "peer")
	if err := first.openCheckpoint(path, "invite", "local", false); err != nil {
		t.Fatal(err)
	}
	first.mu.Lock()
	first.incoming = [][]byte{[]byte("first"), []byte(" line\nnext\n")}
	first.mu.Unlock()
	interrupted := errors.New("interrupted application commit")
	if err := first.ReadLine(64, func(line []byte) error {
		if string(line) != "first line" {
			t.Fatalf("line %q", line)
		}
		return interrupted
	}); !errors.Is(err, interrupted) {
		t.Fatal(err)
	}
	if err := first.Suspend(); err != nil {
		t.Fatal(err)
	}
	resumed := newSession(context.Background(), "peer")
	defer resumed.cancel()
	if err := resumed.openCheckpoint(path, "invite", "local", true); err != nil {
		t.Fatal(err)
	}
	for _, expected := range []string{"first line", "next"} {
		if err := resumed.ReadLine(64, func(line []byte) error {
			if string(line) != expected {
				t.Fatalf("got %q, want %q", line, expected)
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
}

func TestReadLineSpansMoreFramesThanReceiveQueue(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	sender, receiver := newSession(ctx, "receiver"), newSession(ctx, "sender")
	left, right := net.Pipe()
	sender.addPath(left, true)
	receiver.addPath(right, false)
	expected := strings.Repeat("a", 100)
	sent := make(chan error, 1)
	go func() {
		for _, value := range []byte(expected + "\n") {
			if _, err := sender.Write([]byte{value}); err != nil {
				sent <- err
				return
			}
		}
		sent <- nil
	}()
	if err := receiver.ReadLine(256, func(line []byte) error {
		if string(line) != expected {
			t.Errorf("received %q", line)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := <-sent; err != nil {
		t.Fatal(err)
	}
}
