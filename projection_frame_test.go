package geode

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"errors"
	"testing"

	"geodedb.com/geode/proto"
)

func TestBufferedPageLimitBeforeSizeConversion(t *testing.T) {
	for _, size := range []uint32{maxServerMessageBytes, maxServerMessageBytes + 1, ^uint32(0)} {
		var header [lengthPrefixSize]byte
		binary.BigEndian.PutUint32(header[:], size)
		stream := &QUICTransport{br: bufio.NewReader(bytes.NewReader(header[:]))}
		if _, err := stream.br.Peek(lengthPrefixSize); err != nil {
			t.Fatal(err)
		}
		msg, ok, err := stream.TryReceiveProtoBuffered()
		if msg != nil || ok || stream.br.Buffered() != lengthPrefixSize {
			t.Fatal("an incomplete frame was consumed")
		}
		if size > maxServerMessageBytes && !errors.Is(err, proto.ErrInvalidMessage) {
			t.Fatal("accepted oversized page", size, err)
		}
		if size == maxServerMessageBytes && err != nil {
			t.Fatal("rejected an incomplete but permitted page", err)
		}
	}
}
