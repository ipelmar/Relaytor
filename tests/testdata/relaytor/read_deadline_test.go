package relaytor

import (
	"context"
	"errors"
	"os"
	"testing"
	"time"
)

func TestExpiredReadDeadlinePreservesBufferedData(t *testing.T) {
	session := newSession(context.Background(), "peer")
	defer session.cancel()
	session.readBuffer = []byte("hello")
	_ = session.SetReadDeadline(time.Now().Add(-time.Second))
	buffer := make([]byte, 5)
	if n, err := session.Read(buffer); n != 0 || !errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatalf("%d %v", n, err)
	}
	_ = session.SetReadDeadline(time.Time{})
	if n, err := session.Read(buffer); n != 5 || err != nil || string(buffer) != "hello" {
		t.Fatalf("%d %v %q", n, err, buffer)
	}
}
