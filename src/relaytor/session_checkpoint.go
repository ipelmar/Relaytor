package relaytor

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"syscall"

	"github.com/ipelmar/Relaytor/src/internal/protocol"
)

var errClosedCheckpoint = errors.New("session checkpoint is closed")

type sessionCheckpoint struct {
	path           string
	lock           *os.File
	invite         string
	local          string
	closed         bool
	released       bool
	previous       *checkpointData
	journalBytes   int64
	journalRecords int
	journalFailure error
}
type checkpointData struct {
	Version      int
	Invite       string
	Local        string
	Peer         ContactID
	Closed       bool
	Sent         uint64
	Acknowledged uint64
	Received     uint64
	Pending      []sessionFrame
	Incoming     [][]byte
	ReadBuffer   []byte
}

func (checkpoint *sessionCheckpoint) release() {
	if !checkpoint.released {
		checkpoint.released = true
		checkpoint.lock.Close()
	}
}
func (session *Session) saveLocked() error {
	checkpoint := session.checkpoint
	if checkpoint == nil {
		return nil
	}
	if checkpoint.released {
		return errors.New("checkpoint is no longer owned by this session")
	}
	data := checkpointData{1, checkpoint.invite, checkpoint.local, session.PeerID, checkpoint.closed, session.sent, session.acknowledged, session.received, session.pending, session.incoming, session.readBuffer}
	return checkpoint.save(data)
}

func saveCheckpointSnapshot(path string, data checkpointData) error {
	file, err := os.CreateTemp(filepath.Dir(path), ".relaytor-state-")
	if err != nil {
		return err
	}
	defer os.Remove(file.Name())
	err = json.NewEncoder(file).Encode(data)
	if err == nil {
		err = file.Sync()
	}
	closeError := file.Close()
	if err != nil {
		return err
	}
	if closeError != nil {
		return closeError
	}
	if err = os.Rename(file.Name(), path); err != nil {
		return err
	}
	directory, err := os.Open(filepath.Dir(path))
	if err != nil {
		return err
	}
	defer directory.Close()
	return directory.Sync()
}
func readCheckpoint(path string) (checkpointData, error) {
	var data checkpointData
	info, err := os.Lstat(path)
	if err != nil {
		return data, err
	}
	if !info.Mode().IsRegular() || info.Mode().Perm()&0077 != 0 {
		return data, errors.New("checkpoint must be an owner-only regular file")
	}
	file, err := os.Open(path)
	if err != nil {
		return data, err
	}
	defer file.Close()
	if data, err = readCheckpointJournal(file); err != nil {
		return data, err
	}
	if data.Version != 1 && data.Version != 2 {
		return data, errors.New("unsupported checkpoint version")
	}
	if data.Closed {
		return data, errClosedCheckpoint
	}
	if data.Acknowledged > data.Sent || data.Sent-data.Acknowledged != uint64(len(data.Pending)) || len(data.Pending) > 64 || len(data.Incoming) > 64 || len(data.ReadBuffer) > sessionChunkSize {
		return data, errors.New("invalid checkpoint counters")
	}
	for index, frame := range data.Pending {
		if frame.Kind != "data" || frame.Sequence != data.Acknowledged+uint64(index)+1 || len(frame.Data) == 0 || len(frame.Data) > sessionChunkSize {
			return data, errors.New("invalid checkpoint frame")
		}
	}
	for _, chunk := range data.Incoming {
		if len(chunk) == 0 || len(chunk) > sessionChunkSize {
			return data, errors.New("invalid checkpoint receive queue")
		}
	}
	return data, nil
}
func (session *Session) openCheckpoint(path, invite, local string, resume bool) error {
	if path == "" {
		return nil
	}
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		return err
	}
	lock, err := os.OpenFile(path+".lock", os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return err
	}
	if err = syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		lock.Close()
		return errors.New("session checkpoint already in use")
	}
	checkpoint := &sessionCheckpoint{path: path, lock: lock, invite: invite, local: local}
	session.mu.Lock()
	defer session.mu.Unlock()
	if session.ctx.Err() != nil {
		lock.Close()
		return session.ctx.Err()
	}
	if resume {
		data, err := readCheckpoint(path)
		if err != nil {
			lock.Close()
			return err
		}
		if data.Invite != invite || data.Local != local || data.Peer != session.PeerID {
			lock.Close()
			return errors.New("checkpoint identity mismatch")
		}
		session.sent = data.Sent
		session.acknowledged = data.Acknowledged
		session.received = data.Received
		session.pending = data.Pending
		session.incoming = data.Incoming
		session.readBuffer = data.ReadBuffer
	} else {
		if _, err := os.Lstat(path); !errors.Is(err, os.ErrNotExist) {
			lock.Close()
			return errors.New("checkpoint exists; use Resume or a new path")
		}
	}
	session.checkpoint = checkpoint
	if err := session.saveLocked(); err != nil {
		checkpoint.release()
		session.checkpoint = nil
		return err
	}
	return nil
}

// Suspend stops routes without closing the logical session checkpoint. Resume
// reopens it after a restart; the peer must remain alive or resume its own state.
func (session *Session) Suspend() error {
	session.mu.Lock()
	var err error
	if session.checkpoint == nil || !session.checkpoint.released {
		err = session.saveLocked()
	}
	session.mu.Unlock()
	session.cancel()
	<-session.stopped
	return err
}

// Resume restores an opt-in checkpoint with the same local contact identity.
// Bytes already returned by Read are application-owned and are not replayed.
func (client *Client) Resume(ctx context.Context, path string, options SessionOptions) (*Session, error) {
	data, err := readCheckpoint(path)
	if err != nil {
		return nil, err
	}
	invite, err := protocol.ParseInvite(data.Invite)
	if err != nil {
		return nil, err
	}
	options.StatePath = path
	options.resume = true
	return client.startSession(ctx, invite, options)
}

// RemoveClosedCheckpoint removes a finished checkpoint only after acquiring
// its ownership lock. It leaves active, resumable, and unreadable state intact.
func RemoveClosedCheckpoint(path string) (bool, error) {
	lock, err := os.OpenFile(path+".lock", os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return false, err
	}
	defer lock.Close()
	if err = syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		if errors.Is(err, syscall.EWOULDBLOCK) {
			return false, nil
		}
		return false, err
	}
	_, err = readCheckpoint(path)
	if !errors.Is(err, errClosedCheckpoint) {
		if errors.Is(err, os.ErrNotExist) {
			return true, nil
		}
		return false, err
	}
	if err = os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
		return false, err
	}
	return true, nil
}

func (session *Session) saveReadLocked() error {
	// A graceful close has already made this checkpoint non-resumable.
	// Buffered bytes belong to the current reader even after the lock is released.
	if session.checkpoint != nil && session.checkpoint.closed {
		return nil
	}
	return session.saveLocked()
}
