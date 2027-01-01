package relaytor

import (
	"bytes"
	"encoding/json"
	"errors"
	"hash/crc32"
	"io"
	"os"
	"slices"
)

type checkpointDelta struct {
	Sent, Acknowledged, Received uint64
	Closed                       bool
	Pending                      []sessionFrame `json:",omitempty"`
	DropIncoming                 int
	Incoming                     [][]byte `json:",omitempty"`
	ReplaceBuffer                bool     `json:",omitempty"`
	Buffer                       []byte   `json:",omitempty"`
	SkipBuffer                   int      `json:",omitempty"`
}
type checkpointEntry struct {
	Delta    json.RawMessage
	Checksum uint32
}

func rememberCheckpoint(data checkpointData) *checkpointData {
	data.Pending = slices.Clone(data.Pending)
	data.Incoming = slices.Clone(data.Incoming)
	return &data
}

func (checkpoint *sessionCheckpoint) save(data checkpointData) (failure error) {
	if checkpoint.journalFailure != nil {
		return checkpoint.journalFailure
	}
	defer func() {
		if failure != nil {
			checkpoint.journalFailure = failure
		}
	}()
	data.Version = 2
	previous := checkpoint.previous
	if previous == nil || checkpoint.journalBytes > 4<<20 || checkpoint.journalRecords >= 256 {
		return checkpoint.snapshot(data)
	}
	delta := checkpointDelta{Sent: data.Sent, Acknowledged: data.Acknowledged, Received: data.Received, Closed: data.Closed}
	for _, frame := range data.Pending {
		if frame.Sequence > previous.Sent {
			delta.Pending = append(delta.Pending, frame)
		}
	}
	added := int(data.Received - previous.Received)
	if added > len(data.Incoming) {
		return checkpoint.snapshot(data)
	}
	delta.DropIncoming = len(previous.Incoming) + added - len(data.Incoming)
	if delta.DropIncoming < 0 || delta.DropIncoming > len(previous.Incoming) {
		return checkpoint.snapshot(data)
	}
	delta.Incoming = data.Incoming[len(data.Incoming)-added:]
	if bytes.HasSuffix(previous.ReadBuffer, data.ReadBuffer) {
		delta.SkipBuffer = len(previous.ReadBuffer) - len(data.ReadBuffer)
	} else {
		delta.ReplaceBuffer = true
		delta.Buffer = data.ReadBuffer
	}
	payload, err := json.Marshal(delta)
	if err != nil {
		return err
	}
	record, err := json.Marshal(checkpointEntry{payload, crc32.ChecksumIEEE(payload)})
	if err != nil {
		return err
	}
	record = append(record, '\n')
	file, err := os.OpenFile(checkpoint.path, os.O_WRONLY|os.O_APPEND, 0600)
	if err != nil {
		return err
	}
	n, writeErr := file.Write(record)
	if writeErr == nil && n != len(record) {
		writeErr = io.ErrShortWrite
	}
	if writeErr == nil {
		writeErr = file.Sync()
	}
	err = errors.Join(writeErr, file.Close())
	if err != nil {
		return err
	}
	checkpoint.previous = rememberCheckpoint(data)
	checkpoint.journalBytes += int64(n)
	checkpoint.journalRecords++
	return nil
}

func readCheckpointJournal(file io.Reader) (checkpointData, error) {
	var data checkpointData
	raw, err := io.ReadAll(io.LimitReader(file, 16<<20+1))
	if err != nil {
		return data, err
	}
	if len(raw) > 16<<20 {
		return data, errors.New("checkpoint exceeds size limit")
	}
	first, rest, found := bytes.Cut(raw, []byte{'\n'})
	if !found {
		return data, json.Unmarshal(raw, &data)
	}
	if err := json.Unmarshal(first, &data); err != nil {
		return data, err
	}
	if data.Version != 2 {
		return data, nil
	}
	for len(rest) > 0 {
		line, next, complete := bytes.Cut(rest, []byte{'\n'})
		if !complete {
			break
		} // An unflushed trailing record was never acknowledged.
		rest = next
		var entry checkpointEntry
		if err := json.Unmarshal(line, &entry); err != nil {
			return data, err
		}
		if crc32.ChecksumIEEE(entry.Delta) != entry.Checksum {
			return data, errors.New("checkpoint journal checksum mismatch")
		}
		var delta checkpointDelta
		if err := json.Unmarshal(entry.Delta, &delta); err != nil {
			return data, err
		}
		if delta.Acknowledged < data.Acknowledged || delta.Acknowledged > delta.Sent || delta.Sent < data.Sent || delta.Received < data.Received || delta.DropIncoming < 0 || delta.DropIncoming > len(data.Incoming) || delta.SkipBuffer < 0 || delta.SkipBuffer > len(data.ReadBuffer) {
			return data, errors.New("invalid journal transition")
		}
		for len(data.Pending) > 0 && data.Pending[0].Sequence <= delta.Acknowledged {
			data.Pending = data.Pending[1:]
		}
		data.Pending = append(data.Pending, delta.Pending...)
		data.Incoming = append(data.Incoming[delta.DropIncoming:], delta.Incoming...)
		if delta.ReplaceBuffer {
			data.ReadBuffer = delta.Buffer
		} else {
			data.ReadBuffer = data.ReadBuffer[delta.SkipBuffer:]
		}
		data.Sent, data.Acknowledged, data.Received, data.Closed = delta.Sent, delta.Acknowledged, delta.Received, delta.Closed
		if len(data.Pending) > 64 || len(data.Incoming) > 64 || len(data.ReadBuffer) > sessionChunkSize {
			return data, errors.New("journal window exceeds limits")
		}
	}
	return data, nil
}

func (checkpoint *sessionCheckpoint) snapshot(data checkpointData) error {
	if err := saveCheckpointSnapshot(checkpoint.path, data); err != nil {
		return err
	}
	checkpoint.previous = rememberCheckpoint(data)
	checkpoint.journalBytes = 0
	checkpoint.journalRecords = 0
	return nil
}
