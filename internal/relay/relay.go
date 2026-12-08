// Package relay runs inside the target pod's network namespace and turns framed
// TCP flows into UDP traffic to a loopback port.
package relay

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"sync"
	"syscall"
	"time"

	"github.com/Hexay/kubectl-udp-forward/internal/frame"
)

type Relay struct {
	Listener net.Listener
	// IdleExit stops the relay after this long with no flows, so the ephemeral
	// container terminates instead of lingering. Zero means never.
	IdleExit time.Duration
	// Drain keeps the relay serving after ctx ends (SIGTERM in a terminating
	// pod) until it has had no flows for this long, so a forwarder still on the
	// old pod can keep opening flows while it moves to a replacement. Zero
	// stops at once.
	Drain time.Duration
	Log   *slog.Logger
}

func (r *Relay) Serve(ctx context.Context) error {
	var (
		mu     sync.Mutex
		active int
		wait   = r.IdleExit
		idle   *time.Timer
		flows  sync.WaitGroup
	)
	stop := func() { r.Listener.Close() }
	// armIdle needs mu held and no active flows.
	armIdle := func() {
		switch {
		case wait <= 0:
		case idle == nil:
			idle = time.AfterFunc(wait, stop)
		default:
			idle.Reset(wait)
		}
	}
	armIdle()
	ctxStop := context.AfterFunc(ctx, func() {
		if r.Drain <= 0 {
			stop()
			return
		}
		mu.Lock()
		defer mu.Unlock()
		wait = r.Drain
		if active == 0 {
			armIdle()
		}
	})
	defer ctxStop()
	defer flows.Wait()

	for {
		conn, err := r.Listener.Accept()
		if err != nil {
			if errors.Is(err, net.ErrClosed) {
				return nil
			}
			return err
		}
		mu.Lock()
		active++
		if idle != nil {
			idle.Stop()
		}
		mu.Unlock()
		flows.Go(func() {
			if err := Handle(conn); err != nil {
				r.Log.Warn("flow ended", "remote", conn.RemoteAddr(), "err", err)
			}
			mu.Lock()
			active--
			if active == 0 {
				armIdle()
			}
			mu.Unlock()
		})
	}
}

// Handle relays one framed flow to the loopback UDP port named in its header.
// It returns nil when either side ends cleanly.
func Handle(stream io.ReadWriteCloser) error {
	defer stream.Close()
	in := frame.NewReader(stream)
	h, err := in.Header()
	if errors.Is(err, io.EOF) {
		return nil // a forwarder's keepalive flow, closed without a header
	}
	if err != nil {
		return err
	}
	target := &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: int(h.Port)}
	network := "udp4"
	if h.Family == frame.FamilyIPv6 {
		target.IP, network = net.IPv6loopback, "udp6"
	}
	udp, err := net.DialUDP(network, nil, target)
	if err != nil {
		return err
	}
	defer udp.Close()

	done := make(chan error, 2)
	go func() { done <- toUDP(in, udp) }()
	go func() { done <- fromUDP(udp, stream) }()
	err = <-done
	stream.Close()
	udp.Close()
	<-done
	if errors.Is(err, io.EOF) || errors.Is(err, net.ErrClosed) {
		return nil
	}
	return err
}

func toUDP(in *frame.Reader, udp *net.UDPConn) error {
	for {
		p, err := in.Next()
		if err != nil {
			return err
		}
		if _, err := udp.Write(p); err != nil && !refused(err) {
			return err
		}
	}
}

func fromUDP(udp *net.UDPConn, stream io.Writer) error {
	buf := make([]byte, frame.LenSize+frame.MaxDatagram)
	for {
		n, err := udp.Read(buf[frame.LenSize:])
		if refused(err) {
			continue
		}
		if err != nil {
			return err
		}
		if _, err := stream.Write(frame.Encode(buf, n)); err != nil {
			return err
		}
	}
}

// refused reports the ICMP port-unreachable a connected UDP socket surfaces on
// the next call; the target may simply not be listening yet, so keep the flow.
func refused(err error) bool {
	return errors.Is(err, syscall.ECONNREFUSED)
}
