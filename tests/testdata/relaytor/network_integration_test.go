package relaytor

import (
	"bytes"
	"context"
	"io"
	"os"
	"testing"
	"time"
)

// Run by Bettor's simulated network fixture. No live network or fixed ports.
func TestBettorPreparedRoutesAndRecovery(t *testing.T) {
	aliceSocket, bobSocket := os.Getenv("RELAYTOR_TEST_ALICE_SOCKET"), os.Getenv("RELAYTOR_TEST_BOB_SOCKET")
	if aliceSocket == "" || bobSocket == "" {
		t.Skip("requires Bettor simulated network fixture")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 75*time.Second)
	defer cancel()
	aliceClient, bobClient := NewClient(aliceSocket), NewClient(bobSocket)
	bobStatus, err := bobClient.Status(ctx)
	if err != nil {
		t.Fatal(err)
	}
	invite, err := aliceClient.CreateInvite(ctx, bobStatus.ContactID)
	if err != nil {
		t.Fatal(err)
	}
	type result struct {
		session *Session
		err     error
	}
	aliceResult := make(chan result, 1)
	go func() {
		session, err := aliceClient.Listen(ctx, invite, SessionOptions{})
		aliceResult <- result{session, err}
	}()
	bob, err := bobClient.Accept(ctx, invite, SessionOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer bob.Close()
	started := <-aliceResult
	if started.err != nil {
		t.Fatal(started.err)
	}
	alice := started.session
	defer alice.Close()
	exchange := func(sender, receiver *Session, tag byte) {
		t.Helper()
		payload := bytes.Repeat([]byte{tag, 0, 255, '\n'}, 10000)
		sent := make(chan error, 1)
		go func() { _, err := sender.Write(payload); sent <- err }()
		got := make([]byte, len(payload))
		if _, err := io.ReadFull(receiver, got); err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(got, payload) {
			t.Fatal("payload corrupted or duplicated after route failure")
		}
		if err := <-sent; err != nil {
			t.Fatal(err)
		}
	}
	waitReady := func() {
		t.Helper()
		deadline := time.NewTimer(25 * time.Second)
		defer deadline.Stop()
		ticker := time.NewTicker(20 * time.Millisecond)
		defer ticker.Stop()
		for {
			a, b := alice.PathStatus(), bob.PathStatus()
			if a.Incoming == 3 && a.Outgoing == 3 && b.Incoming == 3 && b.Outgoing == 3 {
				return
			}
			select {
			case <-deadline.C:
				t.Fatalf("standby routes were not replenished: Alice %+v Bob %+v", a, b)
			case <-ticker.C:
			}
		}
	}
	waitReady()
	exchange(alice, bob, 1)
	exchange(bob, alice, 2)
	drop := func(session *Session, maximum int) {
		session.mu.Lock()
		paths := make([]*sessionPath, 0)
		for path, outbound := range session.paths {
			if outbound && len(paths) < maximum {
				paths = append(paths, path)
			}
		}
		session.mu.Unlock()
		for _, path := range paths {
			path.close()
		}
	}
	drop(alice, 2)
	exchange(alice, bob, 3)
	waitReady()
	// Lose every sending chain on both endpoints simultaneously. Existing
	// Session handles must continue once fresh capabilities are published.
	drop(alice, 3)
	drop(bob, 3)
	exchange(alice, bob, 4)
	exchange(bob, alice, 5)
	waitReady()
	// A consumed descriptor must not attach again.
	route, err := aliceClient.PrepareReceiveRoute(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer route.Close()
	joined := make(chan error, 1)
	go func() {
		connection, err := route.Accept()
		if err == nil {
			connection.Close()
		}
		joined <- err
	}()
	attached, err := bobClient.AttachReceiveRoute(ctx, route.Descriptor)
	if err != nil {
		t.Fatal(err)
	}
	attached.Close()
	if err := <-joined; err != nil {
		t.Fatal(err)
	}
	rejected, rejectCancel := context.WithTimeout(ctx, 5*time.Second)
	defer rejectCancel()
	if connection, err := bobClient.AttachReceiveRoute(rejected, route.Descriptor); err == nil {
		connection.Close()
		t.Fatal("reused receive capability")
	}
}
