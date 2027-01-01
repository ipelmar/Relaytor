package relaytor

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net"
	"testing"
	"time"
)

func TestRouteRetryBackoffAndReset(t *testing.T) {
	var backoff routeRetryBackoff
	base := time.Second
	for attempt := 0; attempt < 10; attempt++ {
		delay := backoff.next(base, false)
		upper := min(15*time.Second, base*time.Duration(1<<min(attempt, 4)))
		if delay < upper/2 || delay > upper {
			t.Fatalf("retry %d: %v outside [%v,%v]", attempt, delay, upper/2, upper)
		}
	}
	if delay := backoff.next(base, true); delay < base/2 || delay > base {
		t.Fatalf("reset: %v", delay)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if retryRoute(ctx, time.Hour) {
		t.Fatal("canceled retry continued")
	}
}
func TestAdaptiveWindowGrowthReductionAndLimit(t *testing.T) {
	session := newSession(context.Background(), "peer")
	defer session.cancel()
	session.options.AdaptiveSendWindow = true
	session.options.SendWindow = 8
	path := &sessionPath{session: session}
	if path.currentSendWindow() != 4 {
		t.Fatal("initial window")
	}
	path.advanceSendWindow(4)
	if path.currentSendWindow() != 5 {
		t.Fatal("window did not grow")
	}
	path.advanceSendWindow(100)
	if path.currentSendWindow() != 8 {
		t.Fatal("window exceeded cap")
	}
	path.reduceSendWindow()
	if path.currentSendWindow() != 4 {
		t.Fatal("window did not shrink")
	}
	for range 10 {
		path.reduceSendWindow()
	}
	if path.currentSendWindow() != 1 {
		t.Fatal("window fell below one")
	}
}
func BenchmarkSessionTransfer(b *testing.B) {
	for _, adaptive := range []bool{false, true} {
		name := "fixed"
		if adaptive {
			name = "adaptive"
		}
		b.Run(name, func(b *testing.B) {
			sender, receiver := newSession(context.Background(), "peer"), newSession(context.Background(), "peer")
			defer sender.cancel()
			defer receiver.cancel()
			sender.options.AdaptiveSendWindow = adaptive
			left, right := net.Pipe()
			sender.addPath(left, true)
			receiver.addPath(right, false)
			drained := make(chan struct{})
			go func() { defer close(drained); io.Copy(io.Discard, receiver) }()
			defer func() { receiver.cancel(); <-drained }()
			payload := make([]byte, 1<<20)
			b.SetBytes(int64(len(payload)))
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				if _, err := sender.Write(payload); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func TestConcurrentSessionsRecoverDuringTransfer(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	failures := make(chan error, 100)
	for index := range 100 {
		go func(index int) {
			sender, receiver := newSession(ctx, "peer"), newSession(ctx, "peer")
			defer sender.cancel()
			defer receiver.cancel()
			sender.options.AdaptiveSendWindow = true
			left, right := net.Pipe()
			primary := sender.addPath(left, true)
			receiver.addPath(right, false)
			left, right = net.Pipe()
			sender.addPath(left, true)
			receiver.addPath(right, false)
			sender.mu.Lock()
			sender.preferredPath = primary
			sender.mu.Unlock()
			payload := bytes.Repeat([]byte{byte(index)}, 128<<10)
			sent := make(chan error, 1)
			go func() { _, err := sender.Write(payload); sent <- err }()
			received := make([]byte, len(payload))
			_, err := io.ReadFull(receiver, received[:32<<10])
			primary.close()
			if err == nil {
				_, err = io.ReadFull(receiver, received[32<<10:])
			}
			if err == nil && !bytes.Equal(received, payload) {
				err = fmt.Errorf("session %d payload mismatch", index)
			}
			if err != nil {
				sender.cancel()
			}
			writeError := <-sent
			if err == nil {
				err = writeError
			}
			failures <- err
		}(index)
	}
	for range 100 {
		if err := <-failures; err != nil {
			t.Error(err)
		}
	}
}

func TestAdaptiveTransferBackpressure(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	sender, receiver := newSession(ctx, "peer"), newSession(ctx, "peer")
	defer sender.cancel()
	defer receiver.cancel()
	sender.options.AdaptiveSendWindow = true
	left, right := net.Pipe()
	sender.addPath(left, true)
	receiver.addPath(right, false)
	payload := bytes.Repeat([]byte{91}, 2<<20)
	sent := make(chan error, 1)
	go func() { _, err := sender.Write(payload); sent <- err }()
	deadline := time.Now().Add(5 * time.Second)
	for {
		receiver.mu.Lock()
		queued := len(receiver.incoming)
		receiver.mu.Unlock()
		if queued > 64 {
			t.Fatal("receive queue exceeded bound")
		}
		if queued == 64 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("did not reach backpressure")
		}
		time.Sleep(time.Millisecond)
	}
	select {
	case err := <-sent:
		t.Fatalf("write finished before receiver consumed: %v", err)
	default:
	}
	received := make([]byte, len(payload))
	if _, err := io.ReadFull(receiver, received); err != nil {
		t.Fatal(err)
	}
	if err := <-sent; err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(received, payload) {
		t.Fatal("backpressure corrupted data")
	}
}
