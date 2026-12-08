// Package frame is the wire format between the client and the in-pod relay.
//
// One TCP stream carries one UDP flow. The client opens it with a Header, then
// both directions carry datagrams as a 2-byte big-endian length plus payload.
package frame

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
)

const (
	Version     = 1
	MaxDatagram = 65535

	FamilyIPv4 byte = 4
	FamilyIPv6 byte = 6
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

// WriteDatagram sends p as one frame in a single Write, so concurrent writers
// that serialise per call never interleave frames.
func WriteDatagram(w io.Writer, p []byte) error {
	if len(p) > MaxDatagram {
		return fmt.Errorf("datagram of %d bytes exceeds %d", len(p), MaxDatagram)
	}
	buf := make([]byte, 2+len(p))
	binary.BigEndian.PutUint16(buf, uint16(len(p)))
	copy(buf[2:], p)
	_, err := w.Write(buf)
	return err
}

// ReadDatagram reads one frame into buf, which must hold MaxDatagram bytes.
func ReadDatagram(r io.Reader, buf []byte) (int, error) {
	var l [2]byte
	if _, err := io.ReadFull(r, l[:]); err != nil {
		return 0, err
	}
	n := int(binary.BigEndian.Uint16(l[:]))
	if n > len(buf) {
		return 0, fmt.Errorf("frame of %d bytes exceeds buffer of %d", n, len(buf))
	}
	if _, err := io.ReadFull(r, buf[:n]); err != nil {
		return 0, unexpected(err)
	}
	return n, nil
}

func unexpected(err error) error {
	if errors.Is(err, io.EOF) {
		return io.ErrUnexpectedEOF
	}
	return err
}
