package relaytor

import (
	"bufio"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"net"
	"time"
)

// ReceiveRoute identifies the entrance to a prepared circuit. Keep Handle
// secret and exchange the descriptor only in authenticated encrypted records.
// Destination describes a relay, never the receiving endpoint.
type ReceiveRoute struct {
	Destination json.RawMessage `json:"destination"`
	Handle      [32]byte        `json:"handle"`
}

type circuitRequest struct {
	Operation   string          `json:"operation"`
	Destination json.RawMessage `json:"destination,omitempty"`
	Mailbox     string          `json:"mailbox,omitempty"`
	Handle      [32]byte        `json:"handle,omitempty"`
	Record      []byte          `json:"record,omitempty"`
}

func (client *Client) openPrimitive(ctx context.Context, primitive circuitRequest) (*socketStream, json.RawMessage, error) {
	encoded, err := json.Marshal(primitive)
	if err != nil {
		return nil, nil, err
	}
	connection, err := client.dial(ctx)
	if err != nil {
		return nil, nil, err
	}
	successful := false
	defer func() {
		if !successful {
			connection.Close()
		}
	}()
	if err := sendRequest(connection, request{Action: "primitive", Primitive: encoded}); err != nil {
		return nil, nil, err
	}
	reader := bufio.NewReaderSize(connection, maxEncodedLine)
	for {
		response, err := readEvent(reader)
		if err != nil {
			return nil, nil, err
		}
		switch response.Type {
		case "waiting", "progress":
			continue
		case "connected":
			if !json.Valid(response.Metadata) {
				return nil, nil, errors.New("missing circuit destination")
			}
			connection.SetDeadline(time.Time{})
			successful = true
			return &socketStream{connection: connection, reader: reader}, response.Metadata, nil
		default:
			return nil, nil, errors.New("unexpected circuit primitive response")
		}
	}
}

// PreparedRoute holds a receive circuit open until its secret capability is
// used. Close releases local resources. The relay also expires unused routes.
type PreparedRoute struct {
	Descriptor ReceiveRoute
	connection *socketStream
}

// PrepareReceiveRoute constructs the receive chain before publishing its
// encrypted descriptor. Its circuit carries no contact identity.
func (client *Client) PrepareReceiveRoute(ctx context.Context) (*PreparedRoute, error) {
	connection, destination, err := client.openPrimitive(ctx, circuitRequest{Operation: "prepare"})
	if err != nil {
		return nil, err
	}
	prepared := &PreparedRoute{Descriptor: ReceiveRoute{Destination: destination}, connection: connection}
	if err := readCircuitFrame(connection, &prepared.Descriptor.Handle); err != nil {
		connection.Close()
		return nil, err
	}
	if prepared.Descriptor.Handle == ([32]byte{}) {
		connection.Close()
		return nil, errors.New("empty receive capability")
	}
	if err := readCircuitReady(connection); err != nil {
		connection.Close()
		return nil, err
	}
	return prepared, nil
}

// Accept waits for attachment to this single-use receive chain. The resulting
// stream still requires Relaytor contact authentication before application use.
func (route *PreparedRoute) Accept() (net.Conn, error) {
	if err := readCircuitReady(route.connection); err != nil {
		route.Close()
		return nil, err
	}
	return route.connection, nil
}
func (route *PreparedRoute) Close() error { return route.connection.Close() }

// AttachReceiveRoute reaches the remote receive chain through a fresh local
// circuit. It does not establish or authenticate a logical Relaytor session.
func (client *Client) AttachReceiveRoute(ctx context.Context, route ReceiveRoute) (net.Conn, error) {
	if route.Handle == ([32]byte{}) || !json.Valid(route.Destination) {
		return nil, errors.New("invalid receive route")
	}
	connection, _, err := client.openPrimitive(ctx, circuitRequest{Operation: "attach", Destination: route.Destination, Handle: route.Handle})
	if err != nil {
		return nil, err
	}
	return connection, nil
}

func readCircuitReady(reader io.Reader) error {
	var ready bool
	if err := readCircuitFrame(reader, &ready); err != nil {
		return err
	}
	if !ready {
		return errors.New("circuit request declined")
	}
	return nil
}
func readCircuitFrame(reader io.Reader, target any) error {
	var prefix [4]byte
	if _, err := io.ReadFull(reader, prefix[:]); err != nil {
		return err
	}
	length := binary.BigEndian.Uint32(prefix[:])
	if length > 128<<10 {
		return errors.New("oversized circuit frame")
	}
	data := make([]byte, int(length))
	if _, err := io.ReadFull(reader, data); err != nil {
		return err
	}
	return json.Unmarshal(data, target)
}
