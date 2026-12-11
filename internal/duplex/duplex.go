// Package duplex joins a relay stream to a TCP connection.
//
// Each direction's bytes cross the stream as frames, and an empty frame marks
// that direction's end. The end is sent in band because container runtimes
// pass a half-close of a port-forward stream on only after about a second,
// which would stall every client that closes its write side and waits.
package duplex

import (
	"errors"
	"io"
	"sync"

	"github.com/Hexay/kubectl-udp-forward/internal/frame"
)

// chunk is the most payload one frame carries; with its prefix it fits the
// frame.Reader's largest buffer.
const chunk = 16 << 10

var (
	bufs    = sync.Pool{New: func() any { return new([frame.LenSize + chunk]byte) }}
	endMark = []byte{0, 0}
)

type halfCloser interface{ CloseWrite() error }

// Pipe copies both ways between stream and peer until both directions end,
// then closes both. in is stream's read side. A direction that ends cleanly
// half-closes its destination, so the other direction can still finish.
func Pipe(stream io.ReadWriteCloser, in *frame.Reader, peer io.ReadWriteCloser) {
	closeAll := func() {
		stream.Close()
		peer.Close()
	}
	done := make(chan struct{}, 2)
	run := func(direction func() bool) {
		if !direction() {
			closeAll()
		}
		done <- struct{}{}
	}
	go run(func() bool { return toPeer(in, peer) })
	go run(func() bool { return toStream(peer, stream) })
	<-done
	<-done
	closeAll()
}

// toPeer writes the stream's frames to peer up to the end mark, then
// half-closes peer. It reports whether the direction ended cleanly.
func toPeer(in *frame.Reader, peer io.Writer) bool {
	for {
		p, err := in.Next()
		if err != nil {
			return false
		}
		if len(p) == 0 {
			hc, ok := peer.(halfCloser)
			return ok && hc.CloseWrite() == nil
		}
		if _, err := peer.Write(p); err != nil {
			return false
		}
	}
}

// toStream frames what peer sends and ends with the end mark. It reports
// whether the direction ended cleanly.
func toStream(peer io.Reader, stream io.Writer) bool {
	buf := bufs.Get().(*[frame.LenSize + chunk]byte)
	defer bufs.Put(buf)
	for {
		n, err := peer.Read(buf[frame.LenSize:])
		if n > 0 {
			if _, werr := stream.Write(frame.Encode(buf[:], n)); werr != nil {
				return false
			}
		}
		if errors.Is(err, io.EOF) {
			_, werr := stream.Write(endMark)
			return werr == nil
		}
		if err != nil {
			return false
		}
	}
}
