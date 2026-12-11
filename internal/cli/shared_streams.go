package cli

import (
	"context"
	"io"
	"sync"
)

// sharedStreams lends a relay pod's connection to one followed pod. Close
// leaves the connection to the other pods but ends the streams opened here:
// their flows are bound to this pod's address in the relay, so after a switch
// they must be reopened against the new pod, as happens by itself when each
// pod has its own relay.
type sharedStreams struct {
	inner streamOpener

	mu     sync.Mutex
	open   map[*lentStream]struct{}
	closed bool
}

type lentStream struct {
	io.ReadWriteCloser
	from *sharedStreams
}

func (l *lentStream) Close() error {
	l.from.mu.Lock()
	delete(l.from.open, l)
	l.from.mu.Unlock()
	return l.ReadWriteCloser.Close()
}

func newSharedStreams(inner streamOpener) *sharedStreams {
	return &sharedStreams{inner: inner, open: map[*lentStream]struct{}{}}
}

func (s *sharedStreams) Open(ctx context.Context) (io.ReadWriteCloser, error) {
	stream, err := s.inner.Open(ctx)
	if err != nil {
		return nil, err
	}
	l := &lentStream{ReadWriteCloser: stream, from: s}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		stream.Close()
		return nil, errSwitching
	}
	s.open[l] = struct{}{}
	return l, nil
}

func (s *sharedStreams) Close() {
	s.mu.Lock()
	s.closed = true
	open := s.open
	s.open = map[*lentStream]struct{}{}
	s.mu.Unlock()
	for l := range open {
		l.ReadWriteCloser.Close()
	}
}
