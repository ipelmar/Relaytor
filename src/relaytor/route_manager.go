package relaytor

import (
	"context"
	"crypto/ed25519"
	"crypto/hkdf"
	"crypto/sha256"
	"crypto/tls"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"time"

	"github.com/ipelmar/Relaytor/src/internal/protocol"
)

// routePrimitives is the boundary between session policy and Bettor I/O.
type routePrimitives interface {
	PrepareReceiveRoute(context.Context) (*PreparedRoute, error)
	AttachReceiveRoute(context.Context, ReceiveRoute) (net.Conn, error)
	directory(context.Context, string, string, []byte) ([]byte, error)
}
type sessionRouteManager struct{ primitives routePrimitives }

func laneInvitation(invite protocol.Invite, receiver protocol.ContactID, lane int) protocol.Invite {
	sender := invite.Sender
	if sender == receiver {
		sender = invite.Recipient
	}
	secret, _ := hkdf.Key(sha256.New, []byte(invite.Encode()), nil, fmt.Sprintf("relaytor/session/v2/receive/%s/%d", receiver.String(), lane), 32)
	raw := append(append(append([]byte{}, receiver[:]...), sender[:]...), secret...)
	result, _ := protocol.ParseInvite("relaytor1-" + base64.RawURLEncoding.EncodeToString(raw))
	return result
}
func (client *Client) startSession(parent context.Context, invite protocol.Invite, options SessionOptions) (*Session, error) {
	return client.startSessionBefore(parent, invite, options, time.Time{}, nil)
}

func (client *Client) startSessionBefore(parent context.Context, invite protocol.Invite, options SessionOptions, deadline time.Time, key ed25519.PrivateKey) (*Session, error) {

	options, err := normalizeOptions(options)
	if err != nil {
		return nil, err
	}
	if deadline.IsZero() {
		deadline = time.Now().Add(options.Recovery.SetupTimeout)
	}
	if err := parent.Err(); err != nil {
		return nil, err
	}
	if !time.Now().Before(deadline) {
		return nil, context.DeadlineExceeded
	}
	if key == nil {
		key, err = client.identity()
		if err != nil {
			return nil, err
		}
	}
	local := protocol.ContactForKey(key)
	if local != invite.Sender && local != invite.Recipient {
		return nil, errors.New("invitation does not include local identity")
	}
	remote := invite.Sender
	if remote == local {
		remote = invite.Recipient
	}
	certificate, err := contactCertificate(key)
	if err != nil {
		return nil, err
	}
	session := newSession(parent, ContactID(remote.String()))
	session.mu.Lock()
	session.options = options
	session.mu.Unlock()
	if err := session.openCheckpoint(options.StatePath, invite.Encode(), local.String(), options.resume); err != nil {
		session.cancel()
		return nil, err
	}
	manager := &sessionRouteManager{primitives: client}
	for lane := 0; lane < options.PathsPerDirection; lane++ {
		inbound := laneInvitation(invite, local, lane)
		outbound := laneInvitation(invite, remote, lane)
		go manager.maintainIncoming(session, inbound, certificate)
		go manager.maintainOutgoing(session, outbound, certificate)
	}
	if options.OnProgress != nil {
		options.OnProgress(fmt.Sprintf("Preparing encrypted receive routes (%d per direction)", options.PathsPerDirection))
	}
	setup := time.NewTimer(time.Until(deadline))
	defer setup.Stop()
	minimum := options.MinimumPathsPerDirection
	previous := PathStatus{Incoming: -1, Outgoing: -1}
	for {
		session.mu.Lock()
		state := session.stateLocked()
		incoming, outgoing := state.Incoming, state.Outgoing
		changed := session.waitStateChannel()
		ready := incoming >= minimum && outgoing >= minimum && session.ctx.Err() == nil && session.terminal == nil && time.Now().Before(deadline)
		if ready {
			session.ready = true
			session.signalState()
		}
		session.mu.Unlock()
		if ready {
			go func() {
				session.writeMu.Lock()
				defer session.writeMu.Unlock()
				if err := session.deliverPending(); err != nil {
					session.fail(err)
				}
			}()
			go session.monitorAvailability()
			return session, nil
		}
		progress := PathStatus{Incoming: incoming, Outgoing: outgoing}
		if options.OnProgress != nil && progress != previous {
			options.OnProgress(fmt.Sprintf("Establishing routes: %d incoming, %d outgoing (need %d each)", incoming, outgoing, minimum))
			previous = progress
		}
		select {
		case <-session.ctx.Done():
			session.cancel()
			return nil, session.ctx.Err()
		case <-setup.C:
			err := fmt.Errorf("call timed out with %d incoming and %d outgoing routes; make sure the other person accepted the call", incoming, outgoing)
			session.fail(err)
			return nil, err
		case <-changed:
		}
	}
}
func retryRoute(ctx context.Context, interval time.Duration) bool {
	timer := time.NewTimer(interval)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}
func (manager *sessionRouteManager) maintainIncoming(session *Session, invite protocol.Invite, certificate tls.Certificate) {
	var backoff routeRetryBackoff
	for session.ctx.Err() == nil {
		connected := manager.acceptLane(session, invite, certificate)
		if !retryRoute(session.ctx, backoff.next(session.options.Recovery.RouteRetryInterval, connected)) {
			return
		}
	}
}
func (manager *sessionRouteManager) acceptLane(session *Session, invite protocol.Invite, certificate tls.Certificate) bool {
	prepared, err := manager.primitives.PrepareReceiveRoute(session.ctx)
	if err != nil {
		return false
	}
	defer prepared.Close()
	payload, err := json.Marshal(prepared.Descriptor)
	if err != nil {
		return false
	}
	record, err := invite.SealOffer(payload, time.Now())
	if err != nil {
		return false
	}
	publish, cancel := context.WithTimeout(session.ctx, 15*time.Second)
	_, err = manager.primitives.directory(publish, "directory-put", invite.Mailbox(), record)
	cancel()
	if err != nil {
		return false
	}
	prepared.connection.SetReadDeadline(time.Now().Add(80 * time.Second))
	connection, err := prepared.Accept()
	if err != nil {
		return false
	}
	secured, err := invite.Authenticate(session.ctx, connection, certificate, true)
	if err != nil {
		return false
	}
	path := session.addPath(secured, false)
	select {
	case <-path.done:
	case <-session.ctx.Done():
		path.close()
	}
	return true
}
func (manager *sessionRouteManager) maintainOutgoing(session *Session, invite protocol.Invite, certificate tls.Certificate) {
	var backoff routeRetryBackoff
	for session.ctx.Err() == nil {
		connected := false
		lookup, cancel := context.WithTimeout(session.ctx, 15*time.Second)
		record, err := manager.primitives.directory(lookup, "directory-get", invite.Mailbox(), nil)
		cancel()
		if err == nil && len(record) > 0 {
			payload, err := invite.OpenOffer(record, time.Now())
			if err == nil {
				var descriptor ReceiveRoute
				if json.Unmarshal(payload, &descriptor) == nil && descriptor.Handle != ([32]byte{}) {
					connected = manager.connectLane(session, invite, certificate, descriptor)
				}
			}
		}
		if !retryRoute(session.ctx, backoff.next(session.options.Recovery.RouteRetryInterval, connected)) {
			return
		}
	}
}
func (manager *sessionRouteManager) connectLane(session *Session, invite protocol.Invite, certificate tls.Certificate, descriptor ReceiveRoute) bool {
	connection, err := manager.primitives.AttachReceiveRoute(session.ctx, descriptor)
	if err != nil {
		return false
	}
	defer connection.Close()
	secured, err := invite.Authenticate(session.ctx, connection, certificate, false)
	if err != nil {
		return false
	}
	path := session.addPath(secured, true)
	select {
	case <-path.done:
	case <-session.ctx.Done():
		path.close()
	}
	return true
}
func (session *Session) monitorAvailability() {
	var unavailableSince time.Time
	for {
		session.mu.Lock()
		state := session.stateLocked()
		changed := session.waitStateChannel()
		session.mu.Unlock()
		var deadline time.Time
		if state.Incoming > 0 && state.Outgoing > 0 {
			unavailableSince = time.Time{}
		} else {
			if unavailableSince.IsZero() {
				unavailableSince = time.Now()
			}
			deadline = unavailableSince.Add(session.options.Recovery.RecoveryTimeout)
			if !time.Now().Before(deadline) {
				session.fail(errors.New("Relaytor recovery timed out"))
				return
			}
		}
		timer, stop := deadlineChannel(deadline)
		select {
		case <-session.ctx.Done():
			stop()
			return
		case <-changed:
		case <-timer:
		}
		stop()
	}
}

// PathStatus reports live circuit counts without exposing route descriptors.
type PathStatus struct{ Incoming, Outgoing int }

func (session *Session) PathStatus() PathStatus {
	session.mu.Lock()
	defer session.mu.Unlock()
	var status PathStatus
	for _, outbound := range session.paths {
		if outbound {
			status.Outgoing++
		} else {
			status.Incoming++
		}
	}
	return status
}
