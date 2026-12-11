//go:build !linux

package relay

import (
	"net"

	"github.com/Hexay/kubectl-udp-forward/internal/frame"
)

// receiver is the portable stand-in for tests on other systems; the relay
// itself only runs on Linux. See recv_linux.go.
type receiver struct {
	c      net.Conn
	buf    []byte
	frames [1][]byte
}

func newReceiver(c net.Conn) (*receiver, error) {
	return &receiver{c: c, buf: make([]byte, frame.LenSize+frame.MaxDatagram)}, nil
}

func (r *receiver) next() ([][]byte, error) {
	n, err := r.c.Read(r.buf[frame.LenSize:])
	if err != nil {
		return nil, err
	}
	r.frames[0] = frame.Encode(r.buf, n)
	return r.frames[:], nil
}

func (r *receiver) release() {}
