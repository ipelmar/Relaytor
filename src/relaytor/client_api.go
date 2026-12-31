package relaytor

import (
	"context"
	"errors"
	"time"

	"github.com/ipelmar/Relaytor/src/internal/protocol"
)

func (client *Client) Status(ctx context.Context) (Status, error) {
	result, err := client.exchange(ctx, request{Action: "status"}, "status")
	if err != nil {
		return Status{}, err
	}
	key, err := client.identity()
	if err != nil {
		return Status{}, err
	}
	if result.BettorID == "" {
		return Status{}, errors.New("Bettor did not return its peer ID")
	}
	return Status{ContactID: ContactID(protocol.ContactForKey(key).String()), BettorID: result.BettorID, Ready: result.Ready}, nil
}
func (client *Client) CreateInvite(ctx context.Context, recipient ContactID) (Invite, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	remote, err := protocol.ParseContactID(string(recipient))
	if err != nil {
		return "", err
	}
	key, err := client.identity()
	if err != nil {
		return "", err
	}
	invite, err := protocol.NewInvite(protocol.ContactForKey(key), remote)
	if err != nil {
		return "", err
	}
	return Invite(invite.Encode()), nil
}
func (client *Client) directory(ctx context.Context, operation, mailbox string, record []byte) ([]byte, error) {
	stream, _, err := client.openPrimitive(ctx, circuitRequest{Operation: operation, Mailbox: mailbox, Record: record})
	if err != nil {
		return nil, err
	}
	defer stream.Close()
	if operation == "directory-put" || operation == "inbox-put" || operation == "provider-put" {
		return nil, readCircuitReady(stream)
	}
	var result []byte
	if err := readCircuitFrame(stream, &result); err != nil {
		return nil, err
	}
	return result, nil
}
func (client *Client) Incoming(ctx context.Context) (IncomingCall, bool, error) {
	key, err := client.identity()
	if err != nil {
		return IncomingCall{}, false, err
	}
	record, err := client.directory(ctx, "inbox-get", protocol.InboxMailbox(protocol.ContactForKey(key)), nil)
	if err != nil || len(record) == 0 {
		return IncomingCall{}, false, err
	}
	invite, err := protocol.OpenIncomingCall(key, record, time.Now())
	if err != nil {
		return IncomingCall{}, false, err
	}
	return IncomingCall{Caller: ContactID(invite.Sender.String()), Invite: Invite(invite.Encode())}, true, nil
}
func (client *Client) Call(ctx context.Context, recipient ContactID, options SessionOptions) (*Session, error) {
	options, err := normalizeOptions(options)
	if err != nil {
		return nil, err
	}
	deadline := time.Now().Add(options.Recovery.SetupTimeout)
	publish, stopPublish := context.WithDeadline(ctx, deadline)
	defer stopPublish()

	remote, err := protocol.ParseContactID(string(recipient))
	if err != nil {
		return nil, err
	}
	key, err := client.identity()
	if err != nil {
		return nil, err
	}
	invite, err := protocol.NewInvite(protocol.ContactForKey(key), remote)
	if err != nil {
		return nil, err
	}
	record, err := protocol.SealIncomingCall(invite, key, time.Now())
	if err != nil {
		return nil, err
	}
	if _, err := client.directory(publish, "inbox-put", protocol.InboxMailbox(invite.Recipient), record); err != nil {
		return nil, err
	}
	if options.OnProgress != nil {
		options.OnProgress("Incoming call published through Bettor")
	}
	return client.startSessionBefore(ctx, invite, options, deadline, key)
}
func (client *Client) Accept(ctx context.Context, encoded Invite, options SessionOptions) (*Session, error) {
	invite, err := protocol.ParseInvite(string(encoded))
	if err != nil {
		return nil, err
	}
	key, err := client.identity()
	if err != nil {
		return nil, err
	}
	if protocol.ContactForKey(key) != invite.Recipient {
		return nil, errors.New("invite belongs to another recipient")
	}
	return client.startSessionBefore(ctx, invite, options, time.Time{}, key)
}
func (client *Client) Listen(ctx context.Context, encoded Invite, options SessionOptions) (*Session, error) {
	invite, err := protocol.ParseInvite(string(encoded))
	if err != nil {
		return nil, err
	}
	key, err := client.identity()
	if err != nil {
		return nil, err
	}
	if protocol.ContactForKey(key) != invite.Sender {
		return nil, errors.New("invite belongs to another sender")
	}
	return client.startSessionBefore(ctx, invite, options, time.Time{}, key)
}
