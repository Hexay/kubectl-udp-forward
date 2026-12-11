// Package forward serves a local UDP socket and carries each source address's
// traffic as one framed stream to the in-pod relay.
package forward

import (
	"bufio"
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/netip"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Hexay/kubectl-udp-forward/internal/batch"
	"github.com/Hexay/kubectl-udp-forward/internal/frame"
)

// Opener opens a new stream to the relay; one call per UDP session.
type Opener func(ctx context.Context) (io.ReadWriteCloser, error)

// resolve is target with its host replaced by podHost's, when that is set and
// knows one: a relay outside the pod reaches the pod's ports by address.
func resolve(target frame.Header, podHost func() string) frame.Header {
	if podHost != nil {
		if h := podHost(); h != "" {
			target.Host = h
		}
	}
	return target
}

type Forwarder struct {
	Conn   *net.UDPConn
	Open   Opener
	Target frame.Header
	// PodHost, optional: see resolve.
	PodHost func() string
	// Idle closes a session after this long with no datagrams either way.
	Idle time.Duration
	Log  *slog.Logger

	warned atomic.Int64
}

const (
	unreachableEvery = 10 * time.Second
	// queueLen bounds datagrams buffered while a session's stream is opening
	// or slow; beyond it datagrams are dropped, as UDP would.
	queueLen = 256
	// writeBuf batches queued frames into one stream write under load.
	writeBuf = 32 << 10
)

type session struct {
	out      chan *slab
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
		sessions = map[netip.AddrPort]*session{}
	)
	go f.reap(ctx, &mu, sessions)

	buf := make([]byte, frame.MaxDatagram)
	for {
		n, peer, err := f.Conn.ReadFromUDPAddrPort(buf)
		if err != nil {
			if ctx.Err() != nil || errors.Is(err, net.ErrClosed) {
				return nil
			}
			return err
		}
		mu.Lock()
		s := sessions[peer]
		if s == nil {
			s = f.start(ctx, peer, func(done *session) {
				mu.Lock()
				if sessions[peer] == done {
					delete(sessions, peer)
				}
				mu.Unlock()
			})
			sessions[peer] = s
		}
		mu.Unlock()
		s.touch()
		sl := getSlab(buf[:n])
		select {
		case s.out <- sl:
		default:
			putSlab(sl)
			f.Log.Debug("queue full, dropping datagram", "peer", peer)
		}
	}
}

func (f *Forwarder) reap(ctx context.Context, mu *sync.Mutex, sessions map[netip.AddrPort]*session) {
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

func (f *Forwarder) start(parent context.Context, peer netip.AddrPort, onDone func(*session)) *session {
	ctx, cancel := context.WithCancel(parent)
	s := &session{out: make(chan *slab, queueLen), cancel: cancel}
	s.touch()
	f.Log.Info("new udp session", "peer", peer)
	go func() {
		defer onDone(s)
		defer cancel()
		if err := f.run(ctx, s, peer); err != nil && !errors.Is(err, io.EOF) {
			f.Log.Warn("udp session ended", "peer", peer, "err", err)
		}
		drain(s.out)
	}()
	return s
}

func (f *Forwarder) run(ctx context.Context, s *session, peer netip.AddrPort) error {
	stream, err := f.Open(ctx)
	if err != nil {
		return err
	}
	defer stream.Close()
	stop := context.AfterFunc(ctx, func() { stream.Close() })
	defer stop()

	if err := frame.WriteHeader(stream, resolve(f.Target, f.PodHost)); err != nil {
		return err
	}
	readErr := make(chan error, 1)
	go func() {
		in := frame.NewReader(stream)
		if err := in.Status(); err != nil {
			readErr <- err
			return
		}
		// replies that arrived together leave in one system call
		out := batch.NewSender(f.Conn, peer)
		for {
			p, err := in.Next()
			if errors.Is(err, frame.ErrUnreachable) {
				f.warnUnreachable()
				continue
			}
			if err != nil {
				readErr <- err
				return
			}
			s.touch()
			out.Add(p)
			out.Fill(in)
			if err := out.Flush(); err != nil {
				readErr <- err
				return
			}
		}
	}()
	// a writer is held only while frames are queued, not by idle sessions
	var w *bufio.Writer
	defer func() {
		if w != nil {
			putWriter(w)
		}
	}()
	for {
		select {
		case sl := <-s.out:
			if w == nil {
				w = writers.Get().(*bufio.Writer)
				w.Reset(stream)
			}
			_, err := w.Write(sl.frame())
			putSlab(sl)
			if err == nil && len(s.out) == 0 {
				err = w.Flush()
				putWriter(w)
				w = nil
			}
			if err != nil {
				return err
			}
		case err := <-readErr:
			return err
		case <-ctx.Done():
			return nil
		}
	}
}

// warnUnreachable tells the user the target port is closed, which UDP would
// otherwise hide as silence. One warning per unreachableEvery, not per datagram.
func (f *Forwarder) warnUnreachable() {
	now := time.Now().UnixNano()
	last := f.warned.Load()
	if now-last < int64(unreachableEvery) || !f.warned.CompareAndSwap(last, now) {
		return
	}
	target := resolve(f.Target, f.PodHost)
	addr := net.JoinHostPort(target.Host, strconv.Itoa(int(target.Port)))
	f.Log.Warn("nothing is listening on " + addr + "/udp as seen from the pod (port unreachable)")
}

var writers = sync.Pool{New: func() any { return bufio.NewWriterSize(nil, writeBuf) }}

func putWriter(w *bufio.Writer) {
	w.Reset(nil)
	writers.Put(w)
}

func drain(c chan *slab) {
	for {
		select {
		case sl := <-c:
			putSlab(sl)
		default:
			return
		}
	}
}
