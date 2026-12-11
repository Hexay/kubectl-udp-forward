package forward

import (
	"sync"

	"github.com/Hexay/kubectl-udp-forward/internal/frame"
)

// slabSize fits a length prefix plus a typical (MTU-sized) datagram, which
// keeps the per-session queue small; larger datagrams take a bigSlabSize
// buffer. Both are pooled, so the steady state is allocation-free.
const (
	slabSize    = 2048
	bigSlabSize = frame.LenSize + frame.MaxDatagram
)

// slab holds one queued frame: buf[:frame.LenSize+n].
type slab struct {
	buf []byte
	n   int
}

func (s *slab) frame() []byte { return frame.Encode(s.buf, s.n) }

var (
	slabs    = sync.Pool{New: func() any { return &slab{buf: make([]byte, slabSize)} }}
	bigSlabs = sync.Pool{New: func() any { return &slab{buf: make([]byte, bigSlabSize)} }}
)

func getSlab(p []byte) *slab {
	pool := &slabs
	if frame.LenSize+len(p) > slabSize {
		pool = &bigSlabs
	}
	s := pool.Get().(*slab)
	s.n = copy(s.buf[frame.LenSize:], p)
	return s
}

func putSlab(s *slab) {
	if len(s.buf) == slabSize {
		slabs.Put(s)
	} else {
		bigSlabs.Put(s)
	}
}
