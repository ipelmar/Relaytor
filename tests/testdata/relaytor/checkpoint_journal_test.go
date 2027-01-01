package relaytor

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"testing"
)

func TestJournalRestoresPartialReadsAndTruncatedTail(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state")
	session := newSession(context.Background(), "peer")
	if err := session.openCheckpoint(path, "invite", "local", false); err != nil {
		t.Fatal(err)
	}
	session.mu.Lock()
	session.sent = 2
	session.pending = []sessionFrame{{Kind: "data", Sequence: 1, Data: bytes.Repeat([]byte{1}, sessionChunkSize)}, {Kind: "data", Sequence: 2, Data: []byte("two")}}
	if err := session.saveLocked(); err != nil {
		t.Fatal(err)
	}
	info, _ := os.Stat(path)
	session.acknowledged = 1
	session.pending = session.pending[1:]
	if err := session.saveLocked(); err != nil {
		t.Fatal(err)
	}
	next, _ := os.Stat(path)
	if next.Size()-info.Size() > 1000 {
		t.Fatal("ack rewrote payload")
	}
	session.mu.Unlock()
	if err := session.Suspend(); err != nil {
		t.Fatal(err)
	}
	file, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0600)
	if err != nil {
		t.Fatal(err)
	}
	file.WriteString(`{"Delta":`)
	file.Close()
	data, err := readCheckpoint(path)
	if err != nil || data.Acknowledged != 1 || len(data.Pending) != 1 || string(data.Pending[0].Data) != "two" {
		t.Fatalf("restore %+v %v", data, err)
	}
	restored := newSession(context.Background(), "peer")
	defer restored.cancel()
	if err := restored.openCheckpoint(path, "invite", "local", true); err != nil {
		t.Fatal(err)
	}
	restored.mu.Lock()
	for range 270 {
		if err := restored.saveLocked(); err != nil {
			t.Fatal(err)
		}
	}
	restored.mu.Unlock()
	if _, err := readCheckpoint(path); err != nil {
		t.Fatal(err)
	}
}

func TestJournalRestoresConsumedBufferAndRejectsCorruption(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state")
	checkpoint := &sessionCheckpoint{path: path}
	data := checkpointData{Version: 2}
	if err := checkpoint.save(data); err != nil {
		t.Fatal(err)
	}
	data.Received = 1
	data.Incoming = [][]byte{[]byte("hello")}
	if err := checkpoint.save(data); err != nil {
		t.Fatal(err)
	}
	data.Incoming = nil
	data.ReadBuffer = []byte("ello")
	if err := checkpoint.save(data); err != nil {
		t.Fatal(err)
	}
	data.ReadBuffer = data.ReadBuffer[2:]
	if err := checkpoint.save(data); err != nil {
		t.Fatal(err)
	}
	restored, err := readCheckpoint(path)
	if err != nil || string(restored.ReadBuffer) != "lo" || len(restored.Incoming) != 0 || restored.Received != 1 {
		t.Fatalf("restore: %+v, %v", restored, err)
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	corrupt := bytes.Replace(raw, []byte(`"Received":1`), []byte(`"Received":2`), 1)
	if bytes.Equal(raw, corrupt) {
		t.Fatal("test did not corrupt journal")
	}
	if err := os.WriteFile(path, corrupt, 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := readCheckpoint(path); err == nil {
		t.Fatal("corrupt complete journal entry accepted")
	}
}
