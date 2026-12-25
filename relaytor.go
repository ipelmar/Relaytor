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

const apiVersion = 2
const maxFrameBytes = 24 << 10
const maxEncodedLine = 48 << 10

// ContactID is the stable Relaytor identity shared between applications.
// It is not a Bettor libp2p peer ID.
type ContactID string

func ParseContactID(value string) (ContactID, error) {
	decoded, err := base64.RawURLEncoding.Strict().DecodeString(value)
	if err != nil || len(value) != 43 || len(decoded) != 32 || allZero(decoded) {
		return "", errors.New("invalid Relaytor contact ID")
	}
	return ContactID(value), nil
}

func allZero(value []byte) bool {
	for _, item := range value {
		if item != 0 {
			return false
		}
	}
	return true
}

// Invite is an opaque private invitation produced by Bettor and intended for
// its recipient. Treat it as a secret.
type Invite string

func ParseInvite(value string) (Invite, error) {
	if !strings.HasPrefix(value, "relaytor1-") || len(value) != len("relaytor1-")+128 {
		return "", errors.New("invalid Relaytor invite")
	}
	decoded, err := base64.RawURLEncoding.Strict().DecodeString(strings.TrimPrefix(value, "relaytor1-"))
	if err != nil || len(decoded) != 96 || allZero(decoded[:32]) || allZero(decoded[32:64]) || allZero(decoded[64:]) || string(decoded[:32]) == string(decoded[32:64]) {
		return "", errors.New("invalid Relaytor invite")
	}
	return Invite(value), nil
}

// Status describes the local Bettor node and its readiness for calls.
type Status struct {
	ContactID ContactID
	Ready     bool
}

// IncomingCall is a short-lived private call notice. Invite must be kept
// secret and passed to Client.Accept by the intended recipient.
type IncomingCall struct {
	Caller ContactID
	Invite Invite
}

// Client talks to the local Bettor Relaytor API over a Unix socket.
type Client struct{ SocketPath string }

func NewClient(socketPath string) *Client { return &Client{SocketPath: socketPath} }

type contextConnection struct {
	net.Conn
	stop func() bool
}

func (connection *contextConnection) Close() error {
	connection.stop()
	return connection.Conn.Close()
}

// SessionOptions provides status updates while a call is being established.
type SessionOptions struct {
	OnProgress func(string)
}

type request struct {
	Version int    `json:"version"`
	Action  string `json:"action"`
	Contact string `json:"contact,omitempty"`
	Invite  string `json:"invite,omitempty"`
	Data    string `json:"data,omitempty"`
}

type event struct {
	Version int    `json:"version"`
	Type    string `json:"type"`
	Contact string `json:"contact,omitempty"`
	Peer    string `json:"peer,omitempty"`
	Invite  string `json:"invite,omitempty"`
	Text    string `json:"text,omitempty"`
	Data    string `json:"data,omitempty"`
	Ready   bool   `json:"ready,omitempty"`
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

func (client *Client) Status(ctx context.Context) (Status, error) {
	result, err := client.exchange(ctx, request{Action: "status"}, "status")
	if err != nil {
		return Status{}, err
	}
	id, err := ParseContactID(result.Contact)
	if err != nil {
		return Status{}, err
	}
	return Status{ContactID: id, Ready: result.Ready}, nil
}

func (client *Client) CreateInvite(ctx context.Context, recipient ContactID) (Invite, error) {
	if _, err := ParseContactID(string(recipient)); err != nil {
		return "", err
	}
	result, err := client.exchange(ctx, request{Action: "invite", Contact: string(recipient)}, "invite")
	if err != nil {
		return "", err
	}
	return ParseInvite(result.Invite)
}

// Incoming checks the encrypted inbox once. When no call is waiting, found is
// false and err is nil. Apps can poll it with context-aware backoff.
func (client *Client) Incoming(ctx context.Context) (call IncomingCall, found bool, err error) {
	result, err := client.exchangeAny(ctx, request{Action: "incoming"}, "incoming", "waiting")
	if err != nil {
		return IncomingCall{}, false, err
	}
	if result.Type == "waiting" {
		return IncomingCall{}, false, nil
	}
	caller, err := ParseContactID(result.Peer)
	if err != nil {
		return IncomingCall{}, false, err
	}
	invite, err := ParseInvite(result.Invite)
	if err != nil {
		return IncomingCall{}, false, err
	}
	return IncomingCall{Caller: caller, Invite: invite}, true, nil
}

// Call rings a contact and returns a bidirectional byte stream once the other
// side accepts. OnProgress can report setup state without exposing path data.
func (client *Client) Call(ctx context.Context, recipient ContactID, options SessionOptions) (*Session, error) {
	if _, err := ParseContactID(string(recipient)); err != nil {
		return nil, err
	}
	return client.open(ctx, request{Action: "ring", Contact: string(recipient)}, recipient, options)
}

// Accept joins a call notice previously returned by Incoming.
func (client *Client) Accept(ctx context.Context, invite Invite, options SessionOptions) (*Session, error) {
	if _, err := ParseInvite(string(invite)); err != nil {
		return nil, err
	}
	return client.open(ctx, request{Action: "join", Invite: string(invite)}, "", options)
}

// Listen publishes a private invite offer and waits for its recipient to join.
func (client *Client) Listen(ctx context.Context, invite Invite, options SessionOptions) (*Session, error) {
	if _, err := ParseInvite(string(invite)); err != nil {
		return nil, err
	}
	return client.open(ctx, request{Action: "listen", Invite: string(invite)}, "", options)
}

func (client *Client) open(ctx context.Context, value request, expectedPeer ContactID, options SessionOptions) (*Session, error) {
	connection, err := client.dial(ctx)
	if err != nil {
		return nil, err
	}
	if err := sendRequest(connection, value); err != nil {
		connection.Close()
		return nil, err
	}
	reader := bufio.NewReaderSize(connection, maxEncodedLine)
	for {
		result, err := readEvent(reader)
		if err != nil {
			connection.Close()
			return nil, err
		}
		switch result.Type {
		case "progress", "waiting":
			if options.OnProgress != nil {
				options.OnProgress(result.Text)
			}
		case "connected":
			peer, err := ParseContactID(result.Peer)
			if err != nil {
				connection.Close()
				return nil, err
			}
			if expectedPeer != "" && peer != expectedPeer {
				connection.Close()
				return nil, errors.New("Bettor connected to an unexpected contact")
			}
			return &Session{connection: connection, reader: reader, PeerID: peer}, nil
		default:
			connection.Close()
			return nil, fmt.Errorf("unexpected Bettor Relaytor API event %q", result.Type)
		}
	}
}

// Session is a raw byte stream carried through Relaytor. It implements net.Conn
// over Bettor's versioned local API; stream contents may be arbitrary bytes.
type Session struct {
	connection net.Conn
	reader     *bufio.Reader
	readMu     sync.Mutex
	writeMu    sync.Mutex
	buffer     []byte
	PeerID     ContactID
}

func (session *Session) Read(output []byte) (int, error) {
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

func (session *Session) Write(input []byte) (int, error) {
	session.writeMu.Lock()
	defer session.writeMu.Unlock()
	written := 0
	for len(input) > 0 {
		n := len(input)
		if n > maxFrameBytes {
			n = maxFrameBytes
		}
		frame := request{Version: apiVersion, Action: "data", Data: base64.RawURLEncoding.EncodeToString(input[:n])}
		session.connection.SetWriteDeadline(time.Now().Add(10 * time.Second))
		if err := json.NewEncoder(session.connection).Encode(frame); err != nil {
			return written, err
		}
		written += n
		input = input[n:]
	}
	return written, nil
}

func (session *Session) Close() error         { return session.connection.Close() }
func (session *Session) LocalAddr() net.Addr  { return session.connection.LocalAddr() }
func (session *Session) RemoteAddr() net.Addr { return session.connection.RemoteAddr() }
func (session *Session) SetDeadline(deadline time.Time) error {
	return session.connection.SetDeadline(deadline)
}
func (session *Session) SetReadDeadline(deadline time.Time) error {
	return session.connection.SetReadDeadline(deadline)
}
func (session *Session) SetWriteDeadline(deadline time.Time) error {
	return session.connection.SetWriteDeadline(deadline)
}
