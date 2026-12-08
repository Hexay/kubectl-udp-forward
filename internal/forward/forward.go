// Package forward serves a local UDP socket and carries each source address's
// traffic as one framed stream to the in-pod relay.
package forward

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Hexay/kubectl-udp-forward/internal/frame"
)

// Opener opens a new stream to the relay; one call per UDP session.
type Opener func(ctx context.Context) (io.ReadWriteCloser, error)

type Forwarder struct {
	Conn   net.PacketConn
	Open   Opener
	Target frame.Header
	// Idle closes a session after this long with no datagrams either way.
	Idle time.Duration
	Log  *slog.Logger
}

// queueLen bounds datagrams buffered while a session's stream is opening or
// slow; beyond it datagrams are dropped, as UDP would.
const queueLen = 256

type session struct {
	out      chan []byte
	lastSeen atomic.Int64
	cancel   context.CancelFunc
}

func (s *session) touch() { s.lastSeen.Store(time.Now().UnixNano()) }

func (s *session) idleFor(now time.Time) time.Duration {
	return now.Sub(time.Unix(0, s.lastSeen.Load()))
}

// Serve runs until ctx is done or the local socket fails, and closes Conn.
func (f *Forwarder) Serve(ctx context.Context) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stop := context.AfterFunc(ctx, func() { f.Conn.Close() })
	defer stop()

	var (
		mu       sync.Mutex
		sessions = map[string]*session{}
	)
	go f.reap(ctx, &mu, sessions)

	buf := make([]byte, frame.MaxDatagram)
	for {
		n, peer, err := f.Conn.ReadFrom(buf)
		if err != nil {
			if ctx.Err() != nil || errors.Is(err, net.ErrClosed) {
				return nil
			}
			return err
		}
		key := peer.String()
		mu.Lock()
		s := sessions[key]
		if s == nil {
			s = f.start(ctx, peer, func(done *session) {
				mu.Lock()
				if sessions[key] == done {
					delete(sessions, key)
				}
				mu.Unlock()
			})
			sessions[key] = s
		}
		mu.Unlock()
		s.touch()
		select {
		case s.out <- append([]byte(nil), buf[:n]...):
		default:
			f.Log.Debug("queue full, dropping datagram", "peer", key)
		}
	}
}

func (f *Forwarder) reap(ctx context.Context, mu *sync.Mutex, sessions map[string]*session) {
	t := time.NewTicker(max(f.Idle/4, 10*time.Millisecond))
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-t.C:
			mu.Lock()
			for key, s := range sessions {
				if s.idleFor(now) > f.Idle {
					s.cancel()
					delete(sessions, key)
				}
			}
			mu.Unlock()
		}
	}
}

func (f *Forwarder) start(parent context.Context, peer net.Addr, onDone func(*session)) *session {
	ctx, cancel := context.WithCancel(parent)
	s := &session{out: make(chan []byte, queueLen), cancel: cancel}
	s.touch()
	f.Log.Info("new udp session", "peer", peer.String())
	go func() {
		defer onDone(s)
		defer cancel()
		if err := f.run(ctx, s, peer); err != nil && !errors.Is(err, io.EOF) {
			f.Log.Warn("udp session ended", "peer", peer.String(), "err", err)
		}
	}()
	return s
}

func (f *Forwarder) run(ctx context.Context, s *session, peer net.Addr) error {
	stream, err := f.Open(ctx)
	if err != nil {
		return err
	}
	defer stream.Close()
	stop := context.AfterFunc(ctx, func() { stream.Close() })
	defer stop()

	if err := frame.WriteHeader(stream, f.Target); err != nil {
		return err
	}
	readErr := make(chan error, 1)
	go func() {
		buf := make([]byte, frame.MaxDatagram)
		for {
			n, err := frame.ReadDatagram(stream, buf)
			if err != nil {
				readErr <- err
				return
			}
			s.touch()
			if _, err := f.Conn.WriteTo(buf[:n], peer); err != nil {
				readErr <- err
				return
			}
		}
	}()
	for {
		select {
		case p := <-s.out:
			if err := frame.WriteDatagram(stream, p); err != nil {
				return err
			}
		case err := <-readErr:
			return err
		case <-ctx.Done():
			return nil
		}
	}
}
