package batch

import (
	"net"

	"golang.org/x/net/ipv4"
)

type sysSender struct {
	// ipv4.PacketConn batches on IPv6 sockets too: the call is per socket.
	pc   *ipv4.PacketConn
	msgs []ipv4.Message
}

func (y *sysSender) send(s *Sender) error {
	if len(s.queued) == 1 {
		return s.sendOne(s.queued[0])
	}
	if y.pc == nil {
		y.pc = ipv4.NewPacketConn(s.c)
		y.msgs = make([]ipv4.Message, Max)
		bufs := make([][]byte, Max)
		var to net.Addr
		if s.to.IsValid() {
			to = net.UDPAddrFromAddrPort(s.to)
		}
		for i := range y.msgs {
			y.msgs[i].Buffers = bufs[i : i+1 : i+1]
			y.msgs[i].Addr = to
		}
	}
	for i, p := range s.queued {
		y.msgs[i].Buffers[0] = p
	}
	var first error
	for pending := y.msgs[:len(s.queued)]; len(pending) > 0; {
		sent, err := y.pc.WriteBatch(pending, 0)
		if err != nil {
			if first == nil {
				first = err
			}
			sent++
		}
		pending = pending[min(sent, len(pending)):]
	}
	for i := range s.queued {
		y.msgs[i].Buffers[0] = nil
	}
	return first
}
