package relaytor

import (
	"bytes"
	"context"
	"io"
	"os"
	"path/filepath"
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
	aliceState := filepath.Join(t.TempDir(), "alice.json")
	bobState := filepath.Join(t.TempDir(), "bob.json")
	aliceResult := make(chan result, 1)
	go func() {
		session, err := aliceClient.Listen(ctx, invite, SessionOptions{StatePath: aliceState})
		aliceResult <- result{session, err}
	}()
	bob, err := bobClient.Accept(ctx, invite, SessionOptions{StatePath: bobState})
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
	// Recreate both endpoint session objects from their private checkpoints.
	if err := alice.Suspend(); err != nil {
		t.Fatal(err)
	}
	if err := bob.Suspend(); err != nil {
		t.Fatal(err)
	}
	go func() {
		session, err := aliceClient.Resume(ctx, aliceState, SessionOptions{})
		aliceResult <- result{session, err}
	}()
	bob, err = bobClient.Resume(ctx, bobState, SessionOptions{})
	if err != nil {
		t.Fatal(err)
	}
	resumed := <-aliceResult
	if resumed.err != nil {
		t.Fatal(resumed.err)
	}
	alice = resumed.session
	defer alice.Close()
	defer bob.Close()
	exchange(alice, bob, 6)
	exchange(bob, alice, 7)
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
	if err := alice.Close(); err != nil {
		t.Fatal(err)
	}
	if err := bob.Close(); err != nil {
		t.Fatal(err)
	}
	leanInvite, err := aliceClient.CreateInvite(ctx, bobStatus.ContactID)
	if err != nil {
		t.Fatal(err)
	}
	lean := SessionOptions{PathsPerDirection: 1}
	go func() {
		session, err := aliceClient.Listen(ctx, leanInvite, lean)
		aliceResult <- result{session, err}
	}()
	leanBob, err := bobClient.Accept(ctx, leanInvite, lean)
	if err != nil {
		t.Fatal(err)
	}
	defer leanBob.Close()
	leanAlice := <-aliceResult
	if leanAlice.err != nil {
		t.Fatal(leanAlice.err)
	}
	defer leanAlice.session.Close()
	exchange(leanAlice.session, leanBob, 8)
	exchange(leanBob, leanAlice.session, 9)
	for _, session := range []*Session{leanAlice.session, leanBob} {
		status := session.State()
		if status.State != "connected" || status.Incoming != 1 || status.Outgoing != 1 {
			t.Fatalf("unexpected lean path status: %+v", status)
		}
	}

}
