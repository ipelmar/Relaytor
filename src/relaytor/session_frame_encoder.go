package relaytor

import (
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"io"
	"strconv"
)

type sessionFrameEncoder struct{ buffer []byte }

func (encoder *sessionFrameEncoder) write(writer io.Writer, frame sessionFrame) error {
	encoder.buffer = append(encoder.buffer[:0], 0, 0, 0, 0)
	switch frame.Kind {
	case "data", "ack", "ping", "pong", "close", "close-ack":
		encoder.buffer = append(encoder.buffer, `{"kind":"`...)
		encoder.buffer = append(encoder.buffer, frame.Kind...)
		encoder.buffer = append(encoder.buffer, '"')
		if frame.Sequence != 0 {
			encoder.buffer = append(encoder.buffer, `,"sequence":`...)
			encoder.buffer = strconv.AppendUint(encoder.buffer, frame.Sequence, 10)
		}
		if len(frame.Data) > 0 {
			encoder.buffer = append(encoder.buffer, `,"data":"`...)
			encoder.buffer = base64.StdEncoding.AppendEncode(encoder.buffer, frame.Data)
			encoder.buffer = append(encoder.buffer, '"')
		}
		encoder.buffer = append(encoder.buffer, '}')
	default:
		payload, err := json.Marshal(frame)
		if err != nil {
			return err
		}
		encoder.buffer = append(encoder.buffer, payload...)
	}
	binary.BigEndian.PutUint32(encoder.buffer[:4], uint32(len(encoder.buffer)-4))
	packet := encoder.buffer
	for len(packet) > 0 {
		count, err := writer.Write(packet)
		if count < 0 || count > len(packet) {
			return io.ErrShortWrite
		}
		if err != nil {
			return err
		}
		if count == 0 {
			return io.ErrNoProgress
		}
		packet = packet[count:]
	}
	return nil
}
