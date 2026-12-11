package forward

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"sync"

	"github.com/Hexay/kubectl-udp-forward/internal/duplex"
	"github.com/Hexay/kubectl-udp-forward/internal/frame"
)

// TCPForwarder serves a local TCP listener and carries each connection as one
// stream to the in-pod relay.
type TCPForwarder struct {
	Listener net.Listener
	Open     Opener
	Target   frame.Header
	PodHost  func() string
	Log      *slog.Logger
}

// Serve runs until ctx is done or the listener fails, and closes Listener.
func (f *TCPForwarder) Serve(ctx context.Context) error {
	stop := context.AfterFunc(ctx, func() { f.Listener.Close() })
	defer stop()
	var conns sync.WaitGroup
	defer conns.Wait()
	for {
		c, err := f.Listener.Accept()
		if err != nil {
			if ctx.Err() != nil || errors.Is(err, net.ErrClosed) {
				return nil
			}
			return err
		}
		f.Log.Info("new tcp connection", "peer", c.RemoteAddr())
		conns.Go(func() {
			if err := f.handle(ctx, c); err != nil && ctx.Err() == nil {
				f.Log.Warn("tcp connection failed", "peer", c.RemoteAddr(), "err", err)
			}
		})
	}
}

func (f *TCPForwarder) handle(ctx context.Context, c net.Conn) error {
	defer c.Close()
	stream, err := f.Open(ctx)
	if err != nil {
		return err
	}
	defer stream.Close()
	stop := context.AfterFunc(ctx, func() {
		stream.Close()
		c.Close()
	})
	defer stop()

	if err := frame.WriteHeader(stream, resolve(f.Target, f.PodHost)); err != nil {
		return err
	}
	in := frame.NewReader(stream)
	if err := in.Status(); err != nil {
		return err
	}
	duplex.Pipe(stream, in, c)
	return nil
}
