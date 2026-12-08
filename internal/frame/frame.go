// Package frame is the wire format between the client and the in-pod relay.
//
// One TCP stream carries one UDP flow. The client opens it with a Header, then
// both directions carry datagrams as a 2-byte big-endian length plus payload.
package frame

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
)

const (
	Version     = 1
	MaxDatagram = 65535
	// LenSize is the frame prefix; senders read UDP into buf[LenSize:] and
	// call Encode, so a frame is built without copying the payload.
	LenSize = 2

	FamilyIPv4 byte = 4
	FamilyIPv6 byte = 6

	readBufSize = 32 << 10
)

// Header selects the loopback UDP port the relay dials inside the pod.
type Header struct {
	Family byte
	Port   uint16
}

func WriteHeader(w io.Writer, h Header) error {
	var b [4]byte
	b[0] = Version
	b[1] = h.Family
	binary.BigEndian.PutUint16(b[2:], h.Port)
	_, err := w.Write(b[:])
	return err
}

func ReadHeader(r io.Reader) (Header, error) {
	var b [4]byte
	if _, err := io.ReadFull(r, b[:]); err != nil {
		return Header{}, err
	}
	if b[0] != Version {
		return Header{}, fmt.Errorf("unsupported frame version %d", b[0])
	}
	h := Header{Family: b[1], Port: binary.BigEndian.Uint16(b[2:])}
	if h.Family != FamilyIPv4 && h.Family != FamilyIPv6 {
		return Header{}, fmt.Errorf("unsupported address family %d", h.Family)
	}
	if h.Port == 0 {
		return Header{}, errors.New("port 0 is not forwardable")
	}
	return h, nil
}

// Encode writes the length prefix for an n-byte payload already placed at
// buf[LenSize:] and returns the whole frame.
func Encode(buf []byte, n int) []byte {
	binary.BigEndian.PutUint16(buf, uint16(n))
	return buf[:LenSize+n]
}

// Reader yields datagrams from a framed stream without copying them when they
// fit its buffer.
type Reader struct {
	br  *bufio.Reader
	big []byte
}

// NewReader wraps r. The Reader must see the stream from after the Header:
// read the Header through the Reader itself or before wrapping.
func NewReader(r io.Reader) *Reader {
	return &Reader{br: bufio.NewReaderSize(r, readBufSize)}
}

// Header reads the stream header through the Reader's buffer.
func (r *Reader) Header() (Header, error) { return ReadHeader(r.br) }

// Next returns the next datagram. The slice is valid until the next call.
// A stream that ends between frames returns io.EOF.
func (r *Reader) Next() ([]byte, error) {
	l, err := r.br.Peek(LenSize)
	if err != nil {
		if errors.Is(err, io.EOF) && len(l) > 0 {
			err = io.ErrUnexpectedEOF
		}
		return nil, err
	}
	n := int(binary.BigEndian.Uint16(l))
	r.br.Discard(LenSize)
	if n <= r.br.Size() {
		p, err := r.br.Peek(n)
		if err != nil {
			return nil, unexpected(err)
		}
		r.br.Discard(n)
		return p, nil
	}
	if r.big == nil {
		r.big = make([]byte, MaxDatagram)
	}
	if _, err := io.ReadFull(r.br, r.big[:n]); err != nil {
		return nil, unexpected(err)
	}
	return r.big[:n], nil
}

func unexpected(err error) error {
	if errors.Is(err, io.EOF) {
		return io.ErrUnexpectedEOF
	}
	return err
}
