// Package relaytor is the stable application-facing client for Relaytor
// sessions provided by a local Bettor node. Session values are byte streams;
// applications do not need to know about Bettor circuits or relay paths.
package relaytor

import (
	"bufio"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"sync"
	"time"
)

const apiVersion = 3
const maxFrameBytes = 24 << 10
const maxEncodedLine = 48 << 10

type contextConnection struct {
	net.Conn
	stop func() bool
}

func (connection *contextConnection) Close() error {
	connection.stop()
	return connection.Conn.Close()
}

type request struct {
	Primitive json.RawMessage `json:"primitive,omitempty"`
	Version   int             `json:"version"`
	Action    string          `json:"action"`
	Contact   string          `json:"contact,omitempty"`
	Invite    string          `json:"invite,omitempty"`
	Data      string          `json:"data,omitempty"`
}

type event struct {
	Metadata json.RawMessage `json:"metadata,omitempty"`
	Version  int             `json:"version"`
	Type     string          `json:"type"`
	Contact  string          `json:"contact,omitempty"`
	Peer     string          `json:"peer,omitempty"`
	Invite   string          `json:"invite,omitempty"`
	Text     string          `json:"text,omitempty"`
	Data     string          `json:"data,omitempty"`
	Ready    bool            `json:"ready,omitempty"`
}

func (client *Client) dial(ctx context.Context) (net.Conn, error) {
	if client == nil || strings.TrimSpace(client.SocketPath) == "" {
		return nil, errors.New("Relaytor Bettor socket path is empty")
	}
	connection, err := (&net.Dialer{Timeout: 3 * time.Second}).DialContext(ctx, "unix", client.SocketPath)
	if err != nil {
		return nil, fmt.Errorf("connect to Bettor Relaytor API at %s: %w", client.SocketPath, err)
	}
	managed := &contextConnection{Conn: connection}
	managed.stop = context.AfterFunc(ctx, func() { _ = connection.Close() })
	return managed, nil
}

func sendRequest(connection net.Conn, value request) error {
	value.Version = apiVersion
	connection.SetWriteDeadline(time.Now().Add(10 * time.Second))
	return json.NewEncoder(connection).Encode(value)
}

func readEvent(reader *bufio.Reader) (event, error) {
	var value event
	var line []byte
	for {
		fragment, err := reader.ReadSlice('\n')
		if len(line)+len(fragment) > maxEncodedLine {
			return value, errors.New("Relaytor API event exceeded the size limit")
		}
		line = append(line, fragment...)
		if err == nil {
			break
		}
		if !errors.Is(err, bufio.ErrBufferFull) {
			return value, err
		}
	}
	if err := json.Unmarshal(line, &value); err != nil {
		return value, fmt.Errorf("decode Relaytor API event: %w", err)
	}
	if value.Version != apiVersion {
		return value, fmt.Errorf("Bettor Relaytor API version %d is unsupported; need version %d", value.Version, apiVersion)
	}
	if value.Type == "error" {
		return value, errors.New(value.Text)
	}
	return value, nil
}

func (client *Client) exchange(ctx context.Context, value request, expected string) (event, error) {
	return client.exchangeAny(ctx, value, expected)
}

func (client *Client) exchangeAny(ctx context.Context, value request, expected ...string) (event, error) {
	connection, err := client.dial(ctx)
	if err != nil {
		return event{}, err
	}
	defer connection.Close()
	if err := sendRequest(connection, value); err != nil {
		return event{}, err
	}
	reader := bufio.NewReaderSize(connection, maxEncodedLine)
	for {
		result, err := readEvent(reader)
		if err != nil {
			return result, err
		}
		if result.Type == "progress" {
			continue
		}
		matched := false
		for _, accepted := range expected {
			matched = matched || result.Type == accepted
		}
		if !matched {
			return result, fmt.Errorf("unexpected Bettor Relaytor API event %q", result.Type)
		}
		return result, nil
	}
}

// socketStream adapts bounded local API frames to a circuit byte stream.
type socketStream struct {
	connection net.Conn
	reader     *bufio.Reader
	readMu     sync.Mutex
	writeMu    sync.Mutex
	buffer     []byte
	PeerID     ContactID
}

func (session *socketStream) Read(output []byte) (int, error) {
	if len(output) == 0 {
		return 0, nil
	}
	session.readMu.Lock()
	defer session.readMu.Unlock()
	for len(session.buffer) == 0 {
		eventValue, err := readEvent(session.reader)
		if err != nil {
			return 0, err
		}
		switch eventValue.Type {
		case "data":
			decoded, err := base64.RawURLEncoding.Strict().DecodeString(eventValue.Data)
			if err != nil || len(decoded) == 0 || len(decoded) > maxFrameBytes {
				return 0, errors.New("invalid Relaytor data frame")
			}
			session.buffer = decoded
		case "closed":
			return 0, io.EOF
		default:
			return 0, fmt.Errorf("unexpected Bettor Relaytor data event %q", eventValue.Type)
		}
	}
	n := copy(output, session.buffer)
	session.buffer = session.buffer[n:]
	return n, nil
}

func (session *socketStream) Write(input []byte) (int, error) {
	session.writeMu.Lock()
	defer session.writeMu.Unlock()
	written := 0
	for len(input) > 0 {
		n := len(input)
		if n > maxFrameBytes {
			n = maxFrameBytes
		}
		frame := request{Version: apiVersion, Action: "data", Data: base64.RawURLEncoding.EncodeToString(input[:n])}
		if err := json.NewEncoder(session.connection).Encode(frame); err != nil {
			return written, err
		}
		written += n
		input = input[n:]
	}
	return written, nil
}

func (session *socketStream) Close() error         { return session.connection.Close() }
func (session *socketStream) LocalAddr() net.Addr  { return session.connection.LocalAddr() }
func (session *socketStream) RemoteAddr() net.Addr { return session.connection.RemoteAddr() }
func (session *socketStream) SetDeadline(deadline time.Time) error {
	return session.connection.SetDeadline(deadline)
}
func (session *socketStream) SetReadDeadline(deadline time.Time) error {
	return session.connection.SetReadDeadline(deadline)
}
func (session *socketStream) SetWriteDeadline(deadline time.Time) error {
	return session.connection.SetWriteDeadline(deadline)
}
