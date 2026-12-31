package relaytor

import (
	"bufio"
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net"
	"os"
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
		if initial.Version != apiVersion || initial.Action != "primitive" {
			serverErrors <- io.ErrUnexpectedEOF
			return
		}
		encoder := json.NewEncoder(connection)
		_ = encoder.Encode(event{Version: apiVersion, Type: "waiting", Text: "Building test circuit"})
		_ = encoder.Encode(event{Version: apiVersion, Type: "connected", Metadata: json.RawMessage(`{"relay":"fixture"}`)})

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

	client := NewClient(socketPath)
	session, _, err := client.openPrimitive(context.Background(), circuitRequest{Operation: "prepare"})
	if err != nil {
		t.Fatal(err)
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

func TestSocketReadRetainsPartialEventAfterTimeout(t *testing.T) {
	left, right := net.Pipe()
	defer left.Close()
	defer right.Close()
	session := &socketStream{connection: left, reader: bufio.NewReader(left)}
	encoded, err := json.Marshal(event{Version: apiVersion, Type: "data", Data: "aGVsbG8"})
	if err != nil {
		t.Fatal(err)
	}
	prefixWritten := make(chan error, 1)
	go func() { _, err := right.Write(encoded[:12]); prefixWritten <- err }()
	if err = session.SetReadDeadline(time.Now().Add(80 * time.Millisecond)); err != nil {
		t.Fatal(err)
	}
	var output [5]byte
	if _, err = session.Read(output[:]); !errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatalf("expected timeout, got %v", err)
	}
	if err = <-prefixWritten; err != nil {
		t.Fatal(err)
	}
	if err = session.SetReadDeadline(time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	go func() { _, _ = right.Write(append(encoded[12:], '\n')) }()
	if _, err = io.ReadFull(session, output[:]); err != nil || string(output[:]) != "hello" {
		t.Fatalf("%q %v", output, err)
	}
}

func TestSocketDeadlineAppliesToBufferedBytes(t *testing.T) {
	left, right := net.Pipe()
	defer left.Close()
	defer right.Close()
	session := &socketStream{connection: left, buffer: []byte("ok")}
	_ = session.SetDeadline(time.Now().Add(-time.Second))
	var output [2]byte
	if _, err := session.Read(output[:]); !errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatalf("got %v", err)
	}
	_ = session.SetReadDeadline(time.Time{})
	if n, err := session.Read(output[:]); n != 2 || err != nil || string(output[:]) != "ok" {
		t.Fatalf("%q %v", output, err)
	}
}
