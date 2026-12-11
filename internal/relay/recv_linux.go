package relay

import (
	"net"
	"sync"
	"syscall"
	"unsafe"

	"golang.org/x/sys/unix"

	"github.com/Hexay/kubectl-udp-forward/internal/frame"
)

// recvBatch is how many datagrams one recvmmsg call can take.
const recvBatch = 8

type mmsghdr struct {
	hdr unix.Msghdr
	n   uint32
}

// recvBuf holds one batch: each slot has room for a length prefix and a
// datagram of any size.
type recvBuf struct {
	data   [recvBatch][frame.LenSize + frame.MaxDatagram]byte
	iov    [recvBatch]unix.Iovec
	hdrs   [recvBatch]mmsghdr
	frames [recvBatch][]byte
}

var recvBufs = sync.Pool{New: func() any {
	b := new(recvBuf)
	for i := range b.hdrs {
		b.iov[i].Base = &b.data[i][frame.LenSize]
		b.iov[i].SetLen(frame.MaxDatagram)
		b.hdrs[i].hdr.Iov = &b.iov[i]
		b.hdrs[i].hdr.SetIovlen(1)
	}
	return b
}}

// receiver reads datagrams from a connected UDP socket into a pooled recvBuf
// that it holds only from arrival to release. A buffer per idle flow would
// count against the memory limit of the pod the relay runs in.
type receiver struct {
	raw syscall.RawConn
	cur *recvBuf
	// try is built once so that a read allocates nothing; got and readErr
	// are its results.
	try     func(fd uintptr) bool
	got     int
	readErr error
}

func newReceiver(c net.Conn) (*receiver, error) {
	raw, err := c.(*net.UDPConn).SyscallConn()
	r := &receiver{raw: raw}
	r.try = r.read
	return r, err
}

// read takes the datagrams the socket has; false makes raw.Read wait.
func (r *receiver) read(fd uintptr) bool {
	r.cur = recvBufs.Get().(*recvBuf)
	for {
		n, _, errno := unix.Syscall6(unix.SYS_RECVMMSG, fd, uintptr(unsafe.Pointer(&r.cur.hdrs[0])), recvBatch, 0, 0, 0)
		if errno == unix.EINTR {
			continue
		}
		r.got, r.readErr = int(n), nil
		if errno != 0 {
			r.got, r.readErr = 0, errno
		}
		break
	}
	if r.readErr == unix.EAGAIN {
		r.release()
		return false
	}
	return true
}

// next waits for datagrams and returns them as frames, length prefix
// included. Call release when done with them.
func (r *receiver) next() ([][]byte, error) {
	err := r.raw.Read(r.try)
	if err == nil {
		err = r.readErr
	}
	if err != nil {
		r.release()
		return nil, err
	}
	b := r.cur
	for i := range r.got {
		b.frames[i] = frame.Encode(b.data[i][:], int(b.hdrs[i].n))
	}
	return b.frames[:r.got], nil
}

func (r *receiver) release() {
	if r.cur != nil {
		recvBufs.Put(r.cur)
		r.cur = nil
	}
}
