package relaytor

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"testing"
	"time"
)

func TestSessionEncoderMatchesJSONForAllFrameShapes(t *testing.T) {
	var encoder sessionFrameEncoder
	for _, kind := range []string{"data", "ack", "ping", "pong", "close", "close-ack", "<unknown>\""} {
		for _, size := range []int{0, 1, 2, 3, 4, 63, 64, 256, sessionChunkSize} {
			for _, sequence := range []uint64{0, 1, ^uint64(0)} {
				frame := sessionFrame{Kind: kind, Sequence: sequence, Data: bytes.Repeat([]byte{255}, size)}
				var actual bytes.Buffer
				if err := encoder.write(&actual, frame); err != nil {
					t.Fatal(err)
				}
				expected, err := json.Marshal(frame)
				if err != nil {
					t.Fatal(err)
				}
				packet := actual.Bytes()
				if int(binary.BigEndian.Uint32(packet[:4])) != len(expected) || !bytes.Equal(packet[4:], expected) {
					t.Fatalf("wire mismatch for %q size %d", kind, size)
				}
			}
		}
	}
}
func TestAcknowledgementsCoalesceWithoutLosingLatestSequence(t *testing.T) {
	path := &sessionPath{done: make(chan struct{}), writes: make(chan sessionFrame, 1), acknowledgementReady: make(chan struct{}, 1)}
	for sequence := uint64(1); sequence <= 10000; sequence++ {
		if !path.enqueue(sessionFrame{Kind: "ack", Sequence: sequence}) {
			t.Fatal("ack queue saturated")
		}
	}
	if len(path.acknowledgementReady) != 1 || len(path.writes) != 0 {
		t.Fatal("acknowledgements accumulated")
	}
	<-path.acknowledgementReady
	if path.acknowledgedSequence.Load() != 10000 {
		t.Fatal("lost cumulative acknowledgement")
	}
	if !path.enqueue(sessionFrame{Kind: "ack", Sequence: 1}) {
		t.Fatal("duplicate must trigger reply")
	}
	if path.acknowledgedSequence.Load() != 10000 {
		t.Fatal("acknowledgement regressed")
	}
}
func BenchmarkSessionInteractiveEncoding(b *testing.B) {
	for _, size := range []int{0, 64, 256} {
		frame := sessionFrame{Kind: "data", Sequence: 1, Data: make([]byte, size)}
		b.Run(fmt.Sprint(size), func(b *testing.B) {
			b.Run("generic-json", func(b *testing.B) {
				var buffer bytes.Buffer
				encoder := json.NewEncoder(&buffer)
				b.ReportAllocs()
				for b.Loop() {
					buffer.Reset()
					buffer.Write([]byte{0, 0, 0, 0})
					if err := encoder.Encode(&frame); err != nil {
						b.Fatal(err)
					}
					packet := buffer.Bytes()
					packet = packet[:len(packet)-1]
					binary.BigEndian.PutUint32(packet[:4], uint32(len(packet)-4))
					io.Discard.Write(packet)
				}
			})
			b.Run("session-json", func(b *testing.B) {
				var encoder sessionFrameEncoder
				b.ReportAllocs()
				for b.Loop() {
					if err := encoder.write(io.Discard, frame); err != nil {
						b.Fatal(err)
					}
				}
			})
		})
	}
}

type silentAcknowledgementPath struct{ net.Conn }

func (connection *silentAcknowledgementPath) Write(packet []byte) (int, error) {
	if bytes.Contains(packet, []byte(`"kind":"ack"`)) {
		return len(packet), nil
	}
	return connection.Conn.Write(packet)
}
func TestStalledAcknowledgementsUsePreparedFallback(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	sender, receiver := newSession(ctx, "peer"), newSession(ctx, "peer")
	defer sender.cancel()
	defer receiver.cancel()
	sender.options.Recovery.RetransmitInterval = 25 * time.Millisecond
	left, right := net.Pipe()
	primary := sender.addPath(left, true)
	receiver.addPath(&silentAcknowledgementPath{Conn: right}, false)
	left, right = net.Pipe()
	sender.addPath(left, true)
	receiver.addPath(right, false)
	sender.mu.Lock()
	sender.preferredPath = primary
	sender.mu.Unlock()
	payload := []byte("interactive message")
	finished := make(chan error, 1)
	go func() { _, err := sender.Write(payload); finished <- err }()
	output := make([]byte, len(payload))
	if _, err := io.ReadFull(receiver, output); err != nil {
		t.Fatal(err)
	}
	if err := <-finished; err != nil {
		t.Fatalf("standby did not recover stalled ACK: %v", err)
	}
	if !bytes.Equal(output, payload) {
		t.Fatal("corrupted message")
	}
	if sender.State().Outgoing != 2 {
		t.Fatal("recovery depended on destroying the stalled path")
	}
	receiver.SetReadDeadline(time.Now().Add(20 * time.Millisecond))
	if n, err := receiver.Read(output); n != 0 || !errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatalf("duplicate delivery: %d %v", n, err)
	}
}
