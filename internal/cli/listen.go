package cli

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net"
	"strconv"
	"time"

	"github.com/Hexay/kubectl-udp-forward/internal/forward"
	"github.com/Hexay/kubectl-udp-forward/internal/frame"
)

// bound is one local socket and the target its traffic goes to.
type bound struct {
	udp    *net.UDPConn
	tcp    net.Listener
	target frame.Header
	// ownPort: the target is one of the pod's own ports, not another host
	ownPort bool
}

func (b bound) Close() {
	if b.udp != nil {
		b.udp.Close()
	}
	if b.tcp != nil {
		b.tcp.Close()
	}
}

func (b bound) server(fol *follower, idle time.Duration, log *slog.Logger) func(context.Context) error {
	var host func() string
	if b.ownPort && fol.hostOf != nil {
		host = fol.podHost
	}
	if b.tcp != nil {
		return (&forward.TCPForwarder{Listener: b.tcp, Open: fol.Open, Target: b.target, PodHost: host, Log: log}).Serve
	}
	return (&forward.Forwarder{Conn: b.udp, Open: fol.Open, Target: b.target, PodHost: host, Idle: idle, Log: log}).Serve
}

// listen binds every forward on every address. loopback is the pod-side host
// for forwards that name none.
func listen(out io.Writer, addresses []string, ports []portSpec, loopback string) ([]bound, error) {
	required, optional := listenAddresses(addresses)
	var all []bound
	for _, p := range ports {
		target := frame.Header{Proto: p.Proto, Host: p.Host, Port: p.Remote}
		if target.Host == "" {
			target.Host = loopback
		}
		local := int(p.Local)
		for i, addr := range append(required, optional...) {
			b, port, err := bind(p.Proto, net.JoinHostPort(addr, strconv.Itoa(local)))
			if err != nil {
				if i >= len(required) {
					continue
				}
				for _, b := range all {
					b.Close()
				}
				return nil, fmt.Errorf("listening on %s: %w", addr, err)
			}
			local = port
			b.target, b.ownPort = target, p.Host == ""
			all = append(all, b)
			fmt.Fprintf(out, "Forwarding from %s -> %s\n", net.JoinHostPort(addr, strconv.Itoa(port)), p.remote())
		}
	}
	return all, nil
}

func bind(proto frame.Proto, addr string) (bound, int, error) {
	if proto == frame.TCP {
		ln, err := net.Listen("tcp", addr)
		if err != nil {
			return bound{}, 0, err
		}
		return bound{tcp: ln}, ln.Addr().(*net.TCPAddr).Port, nil
	}
	pc, err := net.ListenPacket("udp", addr)
	if err != nil {
		return bound{}, 0, err
	}
	return bound{udp: pc.(*net.UDPConn)}, pc.LocalAddr().(*net.UDPAddr).Port, nil
}
