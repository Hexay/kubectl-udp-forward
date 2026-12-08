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
	Log      *slog.Logger
}

func (r *Relay) Serve(ctx context.Context) error {
	var (
		mu     sync.Mutex
		active int
		idle   *time.Timer
		flows  sync.WaitGroup
	)
	stop := func() { r.Listener.Close() }
	if r.IdleExit > 0 {
		idle = time.AfterFunc(r.IdleExit, stop)
	}
	ctxStop := context.AfterFunc(ctx, stop)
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
			if active == 0 && idle != nil {
				idle.Reset(r.IdleExit)
			}
			mu.Unlock()
		})
	}
}

// Handle relays one framed flow to the loopback UDP port named in its header.
// It returns nil when either side ends cleanly.
func Handle(stream io.ReadWriteCloser) error {
	defer stream.Close()
	h, err := frame.ReadHeader(stream)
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
	go func() { done <- toUDP(stream, udp) }()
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

func toUDP(stream io.Reader, udp *net.UDPConn) error {
	buf := make([]byte, frame.MaxDatagram)
	for {
		n, err := frame.ReadDatagram(stream, buf)
		if err != nil {
			return err
		}
		if _, err := udp.Write(buf[:n]); err != nil && !refused(err) {
			return err
		}
	}
}

func fromUDP(udp *net.UDPConn, stream io.Writer) error {
	buf := make([]byte, frame.MaxDatagram)
	for {
		n, err := udp.Read(buf)
		if refused(err) {
			continue
		}
		if err != nil {
			return err
		}
		if err := frame.WriteDatagram(stream, buf[:n]); err != nil {
			return err
		}
	}
}

// refused reports the ICMP port-unreachable a connected UDP socket surfaces on
// the next call; the target may simply not be listening yet, so keep the flow.
func refused(err error) bool {
	return errors.Is(err, syscall.ECONNREFUSED)
}
