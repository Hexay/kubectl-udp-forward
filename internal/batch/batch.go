// Package batch sends several UDP datagrams with one system call where the
// OS can (sendmmsg on Linux); elsewhere it sends them one by one.
package batch

import (
	"net"
	"net/netip"

	"github.com/Hexay/kubectl-udp-forward/internal/frame"
)

// Max is the most datagrams one Sender holds.
const Max = 16

// Sender collects datagrams for one destination. It is not safe for
// concurrent use; the socket itself may be shared.
type Sender struct {
	c      *net.UDPConn
	to     netip.AddrPort
	queued [][]byte
	sys    sysSender
}

// NewSender sends on c to the given address, or to c's peer when to is the
// zero value and c is connected.
func NewSender(c *net.UDPConn, to netip.AddrPort) *Sender {
	return &Sender{c: c, to: to}
}

func (s *Sender) Len() int { return len(s.queued) }

// Add queues p, which must stay valid until Flush.
func (s *Sender) Add(p []byte) {
	if s.queued == nil {
		s.queued = make([][]byte, 0, Max)
	}
	s.queued = append(s.queued, p)
}

// Fill queues the datagrams r already holds, up to Max in all.
func (s *Sender) Fill(r *frame.Reader) {
	for len(s.queued) < Max {
		p, ok := r.NextBuffered()
		if !ok {
			return
		}
		s.queued = append(s.queued, p)
	}
}

// Flush sends everything queued. A datagram that fails is dropped and the
// rest are still sent; the first error is returned.
func (s *Sender) Flush() error {
	err := s.sys.send(s)
	clear(s.queued)
	s.queued = s.queued[:0]
	return err
}

func (s *Sender) sendOne(p []byte) error {
	if s.to.IsValid() {
		_, err := s.c.WriteToUDPAddrPort(p, s.to)
		return err
	}
	_, err := s.c.Write(p)
	return err
}
