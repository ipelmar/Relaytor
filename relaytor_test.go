package relaytor

import (
	"bufio"
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"io"
	"net"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func testContactID() ContactID {
	return ContactID(base64.RawURLEncoding.EncodeToString(bytes.Repeat([]byte{0x42}, 32)))
}

func TestSessionCarriesUnmodifiedBinaryData(t *testing.T) {
	socketPath := filepath.Join(t.TempDir(), "bettor.sock")
	listener, err := net.Listen("unix", socketPath)
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()

	contactID := testContactID()
	peerID := contactID
	input := make([]byte, maxFrameBytes*2+73)
	for index := range input {
		input[index] = byte(index * 31)
	}
	input[0], input[1], input[2] = 0, '\n', 0xff
	serverErrors := make(chan error, 1)
	go func() {
		connection, err := listener.Accept()
		if err != nil {
			serverErrors <- err
			return
		}
		defer connection.Close()
		decoder := json.NewDecoder(connection)
		var initial request
		if err := decoder.Decode(&initial); err != nil {
			serverErrors <- err
			return
		}
		if initial.Version != apiVersion || initial.Action != "ring" || initial.Contact != string(contactID) {
			serverErrors <- io.ErrUnexpectedEOF
			return
		}
		encoder := json.NewEncoder(connection)
		_ = encoder.Encode(event{Version: apiVersion, Type: "waiting", Text: "Building test circuit"})
		_ = encoder.Encode(event{Version: apiVersion, Type: "connected", Peer: string(peerID)})

		var received []byte
		for len(received) < len(input) {
			var frame request
			if err := decoder.Decode(&frame); err != nil {
				serverErrors <- err
				return
			}
			if frame.Version != apiVersion || frame.Action != "data" {
				serverErrors <- io.ErrUnexpectedEOF
				return
			}
			chunk, err := base64.RawURLEncoding.Strict().DecodeString(frame.Data)
			if err != nil {
				serverErrors <- err
				return
			}
			received = append(received, chunk...)
		}
		if !bytes.Equal(received, input) {
			serverErrors <- io.ErrUnexpectedEOF
			return
		}
		payload := []byte{0xff, 0x00, '\n', 'x'}
		_ = encoder.Encode(event{Version: apiVersion, Type: "data", Data: base64.RawURLEncoding.EncodeToString(payload)})
		serverErrors <- nil
	}()

	var progress []string
	client := NewClient(socketPath)
	session, err := client.Call(context.Background(), contactID, SessionOptions{
		OnProgress: func(text string) { progress = append(progress, text) },
	})
	if err != nil {
		t.Fatal(err)
	}
	if session.PeerID != peerID {
		t.Fatalf("peer ID = %q, want %q", session.PeerID, peerID)
	}
	if len(progress) != 1 || progress[0] != "Building test circuit" {
		t.Fatalf("progress = %#v", progress)
	}
	if count, err := session.Write(input); err != nil || count != len(input) {
		t.Fatalf("write returned %d, %v", count, err)
	}
	output := make([]byte, 4)
	if count, err := io.ReadFull(session, output); err != nil || !bytes.Equal(output, []byte{0xff, 0x00, '\n', 'x'}) || count != 4 {
		t.Fatalf("read returned %x, %d, %v", output, count, err)
	}
	if err := <-serverErrors; err != nil {
		t.Fatal(err)
	}
	if err := session.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestIncomingWithoutCallReturnsNotFound(t *testing.T) {
	socketPath := filepath.Join(t.TempDir(), "bettor.sock")
	listener, err := net.Listen("unix", socketPath)
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	go func() {
		connection, err := listener.Accept()
		if err != nil {
			return
		}
		defer connection.Close()
		var request request
		_ = json.NewDecoder(connection).Decode(&request)
		_ = json.NewEncoder(connection).Encode(event{Version: apiVersion, Type: "waiting"})
	}()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	call, found, err := NewClient(socketPath).Incoming(ctx)
	if err != nil || found || call != (IncomingCall{}) {
		t.Fatalf("Incoming returned %#v, %t, %v", call, found, err)
	}
}

func TestContactAndInviteValidation(t *testing.T) {
	if _, err := ParseContactID(strings.Repeat("x", 43)); err == nil {
		t.Fatal("accepted malformed contact ID")
	}
	if _, err := ParseInvite("relaytor1-" + strings.Repeat("!", 128)); err == nil {
		t.Fatal("accepted malformed invite encoding")
	}
}

func TestReadEventRejectsOversizedLine(t *testing.T) {
	reader := bufio.NewReaderSize(strings.NewReader(strings.Repeat("x", maxEncodedLine+1)+"\n"), 1024)
	if _, err := readEvent(reader); err == nil {
		t.Fatal("accepted oversized event")
	}
}
