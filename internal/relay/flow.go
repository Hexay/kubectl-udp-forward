package relay

import (
	"errors"
	"io"
	"net"
	"net/netip"
	"strconv"
	"sync"
	"syscall"
	"time"

	"github.com/Hexay/kubectl-udp-forward/internal/batch"
	"github.com/Hexay/kubectl-udp-forward/internal/duplex"
	"github.com/Hexay/kubectl-udp-forward/internal/frame"
)

// dialTimeout bounds resolving and connecting to a flow's target.
const dialTimeout = 10 * time.Second

// Handle relays one flow to the target named in its header. It returns nil
// when either side ends cleanly.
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
	if h.Proto == frame.Ping {
		if err := frame.WriteStatus(stream, nil); err != nil {
			return err
		}
		io.Copy(io.Discard, in.Raw())
		return nil
	}
	addr := net.JoinHostPort(h.Host, strconv.Itoa(int(h.Port)))
	target, dialErr := net.DialTimeout(h.Proto.String(), addr, dialTimeout)
	if err := frame.WriteStatus(stream, dialErr); err != nil || dialErr != nil {
		return errors.Join(dialErr, err)
	}
	defer target.Close()
	if h.Proto == frame.TCP {
		duplex.Pipe(stream, in.Raw(), target)
		return nil
	}

	// whichever direction ends first closes both ends and names the cause
	out := &lockedWriter{w: stream}
	var (
		once  sync.Once
		cause error
	)
	end := func(err error) {
		once.Do(func() { cause = err })
		stream.Close()
		target.Close()
	}
	sent := make(chan struct{})
	go func() {
		end(toUDP(in, target, out))
		close(sent)
	}()
	end(fromUDP(target, out))
	<-sent
	if errors.Is(cause, io.EOF) || errors.Is(cause, net.ErrClosed) {
		return nil
	}
	return cause
}

// lockedWriter lets both directions of a UDP flow write to the stream: one
// carries datagrams, either may report the target unreachable.
type lockedWriter struct {
	mu sync.Mutex
	w  io.Writer
	// bufs is a field so that writeAll does not allocate
	bufs net.Buffers
}

func (l *lockedWriter) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.w.Write(p)
}

// writeAll writes the frames in order, as one writev where the stream is a
// TCP connection. It consumes the slice.
func (l *lockedWriter) writeAll(frames [][]byte) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if len(frames) == 1 {
		_, err := l.w.Write(frames[0])
		return err
	}
	l.bufs = frames
	_, err := l.bufs.WriteTo(l.w)
	return err
}

func toUDP(in *frame.Reader, udp net.Conn, back io.Writer) error {
	// datagrams that arrived together leave in one system call
	out := batch.NewSender(udp.(*net.UDPConn), netip.AddrPort{})
	for {
		p, err := in.Next()
		if err != nil {
			return err
		}
		out.Add(p)
		out.Fill(in)
		if err = out.Flush(); refused(err) {
			_, err = back.Write(frame.Unreachable)
		}
		if err != nil {
			return err
		}
	}
}

func fromUDP(udp net.Conn, stream *lockedWriter) error {
	rx, err := newReceiver(udp)
	if err != nil {
		return err
	}
	for {
		frames, err := rx.next()
		switch {
		case refused(err):
			_, err = stream.Write(frame.Unreachable)
		case err == nil:
			err = stream.writeAll(frames)
			rx.release()
		}
		if err != nil {
			return err
		}
	}
}

// refused reports the ICMP port-unreachable a connected UDP socket surfaces on
// its next call. The target may simply not be listening yet, so the flow is
// kept and the client is told.
func refused(err error) bool {
	return errors.Is(err, syscall.ECONNREFUSED)
}
