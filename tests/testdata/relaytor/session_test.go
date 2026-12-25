package relaytor

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"os"
	"sync"
	"testing"
	"time"
)

type lostAcknowledgement struct {
	net.Conn
	once sync.Once
}

func (connection *lostAcknowledgement) Write(data []byte) (int, error) {
	var frame sessionFrame
	if len(data) > 4 && json.Unmarshal(data[4:], &frame) == nil && frame.Kind == "ack" {
		dropped := false
		connection.once.Do(func() { dropped = true; connection.Conn.Close() })
		if dropped {
			return len(data), nil
		}
	}
	return connection.Conn.Write(data)
}
func TestSessionRecoversWithoutDuplicateDelivery(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	alice, bob := newSession(ctx, "bob"), newSession(ctx, "alice")
	defer alice.Close()
	defer bob.Close()
	// Every initial outbound route loses its first acknowledgement after the
	// receiver has accepted data. The same frame must be replayed on a replacement.
	for index := 0; index < 3; index++ {
		outbound, inbound := net.Pipe()
		alice.addPath(outbound, true)
		bob.addPath(&lostAcknowledgement{Conn: inbound}, false)
	}
	reverseOut, reverseIn := net.Pipe()
	bob.addPath(reverseOut, true)
	alice.addPath(reverseIn, false)
	payload := bytes.Repeat([]byte{0, 255, '\n', 17}, 20000)
	done := make(chan error, 1)
	go func() { _, err := alice.Write(payload); done <- err }()
	received := make([]byte, len(payload))
	// Wait for all failing routes to disappear, then supply a healthy replacement.
	go func() {
		for ctx.Err() == nil {
			if alice.PathStatus().Outgoing == 0 {
				outbound, inbound := net.Pipe()
				alice.addPath(outbound, true)
				bob.addPath(inbound, false)
				return
			}
			time.Sleep(10 * time.Millisecond)
		}
	}()
	if _, err := io.ReadFull(bob, received); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(payload, received) {
		t.Fatal("recovery changed byte order or contents")
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	bob.SetReadDeadline(time.Now().Add(30 * time.Millisecond))
	if _, err := bob.Read(make([]byte, 1)); !errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatalf("duplicate data or wrong deadline error: %v", err)
	}
	bob.SetReadDeadline(time.Time{})
	go func() { _, err := bob.Write([]byte("reply")); done <- err }()
	reply := make([]byte, 5)
	if _, err := io.ReadFull(alice, reply); err != nil || string(reply) != "reply" {
		t.Fatalf("reverse stream %q: %v", reply, err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}
func TestSessionCancellationUnblocksIO(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	session := newSession(ctx, "peer")
	done := make(chan error, 2)
	go func() { _, err := session.Read(make([]byte, 1)); done <- err }()
	go func() { _, err := session.Write([]byte("pending")); done <- err }()
	cancel()
	for range 2 {
		select {
		case err := <-done:
			if err == nil {
				t.Fatal("expected cancellation error")
			}
		case <-time.After(time.Second):
			t.Fatal("blocked after cancellation")
		}
	}
}

func TestSessionGracefulClose(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	alice, bob := newSession(ctx, "bob"), newSession(ctx, "alice")
	out, in := net.Pipe()
	alice.addPath(out, true)
	bob.addPath(in, false)
	if err := alice.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := bob.Read(make([]byte, 1)); err != io.EOF {
		t.Fatalf("peer close: %v", err)
	}
}
