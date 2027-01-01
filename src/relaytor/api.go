// Package relaytor manages authenticated, recoverable contact-ID byte streams over Bettor.
package relaytor

import (
	"encoding/base64"
	"errors"
	"strings"
)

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

// Invite is an opaque private invitation produced by Relaytor and intended for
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
	BettorID  string
	Ready     bool
}

// IncomingCall is a short-lived private call notice. Invite must be kept
// secret and passed to Client.Accept by the intended recipient.
type IncomingCall struct {
	Caller ContactID
	Invite Invite
}

// Client talks to the local Bettor circuit API over a Unix socket.
type Client struct {
	SocketPath   string
	IdentityPath string
}

func NewClient(socketPath string) *Client { return &Client{SocketPath: socketPath} }

// SessionOptions provides status updates while a call is being established.
type SessionOptions struct {
	OnProgress func(string)
	Recovery   RecoveryOptions
	SendWindow int
	// AdaptiveSendWindow grows the active window on acknowledgements and reduces it on timeout.
	// SendWindow remains the hard upper bound.
	AdaptiveSendWindow bool
	// MinimumPathsPerDirection controls when setup returns. Zero waits for all three paths.
	MinimumPathsPerDirection int
	// PathsPerDirection sets the number of maintained paths. Zero uses three.
	// Configure the same value on both endpoints for reduced resource use.
	PathsPerDirection int
	// StatePath enables private, durable session checkpoints. Use Resume after restart.
	StatePath string
	resume    bool
}
