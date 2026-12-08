package forward

import (
	"sync"

	"github.com/Hexay/kubectl-udp-forward/internal/frame"
)

// slabSize fits a length prefix plus a typical (MTU-sized) datagram; larger
// datagrams get an exact-size buffer that is not pooled. Pooled slabs keep the
// per-session queue small and the steady state allocation-free.
const slabSize = 2048

// slab holds one queued frame: buf[:frame.LenSize+n].
type slab struct {
	buf []byte
	n   int
}

func (s *slab) frame() []byte { return frame.Encode(s.buf, s.n) }

var slabs = sync.Pool{New: func() any { return &slab{buf: make([]byte, slabSize)} }}

func getSlab(p []byte) *slab {
	var s *slab
	if frame.LenSize+len(p) <= slabSize {
		s = slabs.Get().(*slab)
	} else {
		s = &slab{buf: make([]byte, frame.LenSize+len(p))}
	}
	s.n = copy(s.buf[frame.LenSize:], p)
	return s
}

func putSlab(s *slab) {
	if len(s.buf) == slabSize {
		slabs.Put(s)
	}
}
