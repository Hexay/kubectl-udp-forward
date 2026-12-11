// Package frame is the wire format between the client and the in-pod relay.
//
// One stream carries one flow. The client opens it with a Header and the relay
// answers with a status once it has dialled the target (at once for a Ping). A UDP flow then carries
// datagrams both ways as a 2-byte big-endian length plus payload; a TCP flow
// carries its bytes in the same frames (see package duplex).
package frame

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
)

const (
	Version = 2
	// MaxDatagram is the largest UDP payload (IPv6 without jumbograms), which
	// leaves the lengths above it free for control frames.
	MaxDatagram = 65527
	// LenSize is the frame prefix; senders read UDP into buf[LenSize:] and
	// call Encode, so a frame is built without copying the payload.
	LenSize = 2

	controlLen      = 0xFFFF
	ctrlUnreachable = 1

	statusOK, statusErr = 0, 1
)

type Proto byte

const (
	UDP Proto = 1
	TCP Proto = 2
	// Ping asks only for the status answer; the relay then holds the flow
	// open. It has no target.
	Ping Proto = 3
)

func (p Proto) String() string {
	if p == TCP {
		return "tcp"
	}
	return "udp"
}

// Header names what the relay dials from inside the pod.
type Header struct {
	Proto Proto
	Host  string
	Port  uint16
}

// ErrUnreachable is returned by Reader.Next when the relay reports that the
// UDP target answered with ICMP port unreachable. The flow stays usable.
var ErrUnreachable = errors.New("port unreachable")

// Unreachable is the control frame the relay sends for ErrUnreachable.
var Unreachable = []byte{0xFF, 0xFF, ctrlUnreachable}

func WritePing(w io.Writer) error {
	_, err := w.Write([]byte{Version, byte(Ping), 0, 0, 0})
	return err
}

func WriteHeader(w io.Writer, h Header) error {
	if len(h.Host) == 0 || len(h.Host) > 255 {
		return fmt.Errorf("host %q must be 1 to 255 bytes", h.Host)
	}
	b := make([]byte, 0, 5+len(h.Host))
	b = append(b, Version, byte(h.Proto))
	b = binary.BigEndian.AppendUint16(b, h.Port)
	b = append(b, byte(len(h.Host)))
	b = append(b, h.Host...)
	_, err := w.Write(b)
	return err
}

func ReadHeader(r io.Reader) (Header, error) {
	var b [5]byte
	if _, err := io.ReadFull(r, b[:1]); err != nil {
		return Header{}, err
	}
	if b[0] != Version {
		return Header{}, fmt.Errorf("unsupported frame version %d", b[0])
	}
	if _, err := io.ReadFull(r, b[1:]); err != nil {
		return Header{}, unexpected(err)
	}
	h := Header{Proto: Proto(b[1]), Port: binary.BigEndian.Uint16(b[2:])}
	if h.Proto == Ping {
		return h, nil
	}
	if h.Proto != UDP && h.Proto != TCP {
		return Header{}, fmt.Errorf("unsupported protocol %d", b[1])
	}
	if h.Port == 0 {
		return Header{}, errors.New("port 0 is not forwardable")
	}
	if b[4] == 0 {
		return Header{}, errors.New("empty host")
	}
	host := make([]byte, b[4])
	if _, err := io.ReadFull(r, host); err != nil {
		return Header{}, unexpected(err)
	}
	h.Host = string(host)
	return h, nil
}

// WriteStatus is the relay's answer to a Header: nil once the target is
// dialled, or why it could not be.
func WriteStatus(w io.Writer, dialErr error) error {
	if dialErr == nil {
		_, err := w.Write([]byte{statusOK})
		return err
	}
	msg := dialErr.Error()
	msg = msg[:min(len(msg), 1024)]
	b := binary.BigEndian.AppendUint16([]byte{statusErr}, uint16(len(msg)))
	_, err := w.Write(append(b, msg...))
	return err
}

// RemoteError is a dial failure reported by the relay.
type RemoteError string

func (e RemoteError) Error() string { return string(e) }

func ReadStatus(r io.Reader) error {
	var b [3]byte
	if _, err := io.ReadFull(r, b[:1]); err != nil {
		return err
	}
	if b[0] == statusOK {
		return nil
	}
	if _, err := io.ReadFull(r, b[1:]); err != nil {
		return unexpected(err)
	}
	msg := make([]byte, binary.BigEndian.Uint16(b[1:]))
	if _, err := io.ReadFull(r, msg); err != nil {
		return unexpected(err)
	}
	return RemoteError(msg)
}

// Encode writes the length prefix for an n-byte payload already placed at
// buf[LenSize:] and returns the whole frame.
func Encode(buf []byte, n int) []byte {
	binary.BigEndian.PutUint16(buf, uint16(n))
	return buf[:LenSize+n]
}
