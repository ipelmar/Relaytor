package relaytor

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"io"
	"testing"
)

func TestReusableSessionFramesPreserveWireAndPayload(t *testing.T) {
	var encoder sessionFrameEncoder
	var reader frameReader
	var stream bytes.Buffer
	var received sessionFrame
	first := sessionFrame{Kind: "data", Sequence: 3, Data: bytes.Repeat([]byte{42}, sessionChunkSize)}
	for _, frame := range []sessionFrame{first, {Kind: "ping"}} {
		stream.Reset()
		if err := encoder.write(&stream, frame); err != nil {
			t.Fatal(err)
		}
		encoded, err := json.Marshal(frame)
		if err != nil {
			t.Fatal(err)
		}
		expected := append(binary.BigEndian.AppendUint32(nil, uint32(len(encoded))), encoded...)
		if !bytes.Equal(stream.Bytes(), expected) {
			t.Fatal("reusable encoder changed the wire frame")
		}
		var decoded sessionFrame
		if err := reader.read(&stream, &decoded); err != nil {
			t.Fatal(err)
		}
		if frame.Kind == "data" {
			received = decoded
		}
	}
	if !bytes.Equal(received.Data, first.Data) {
		t.Fatal("reading a later frame modified an earlier payload")
	}
}

func BenchmarkSessionFrameEncoding(b *testing.B) {
	frame := sessionFrame{Kind: "data", Sequence: 3, Data: bytes.Repeat([]byte{42}, sessionChunkSize)}
	b.Run("marshal-then-frame", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			encoded, _ := json.Marshal(frame)
			packet := append(binary.BigEndian.AppendUint32(nil, uint32(len(encoded))), encoded...)
			_, _ = io.Discard.Write(packet)
		}
	})
	b.Run("reusable-frame", func(b *testing.B) {
		var encoder sessionFrameEncoder
		b.ReportAllocs()
		for range b.N {
			if err := encoder.write(io.Discard, frame); err != nil {
				b.Fatal(err)
			}
		}
	})
}
