// Package duplex joins a relay stream to a TCP connection.
package duplex

import "io"

type halfCloser interface{ CloseWrite() error }

// Pipe copies both ways between stream and peer until both directions end,
// then closes both. buffered is stream's read side, which a frame.Reader has
// already read ahead on. A direction that ends cleanly half-closes its
// destination where it can, so the other direction can still finish.
func Pipe(stream io.ReadWriteCloser, buffered io.Reader, peer io.ReadWriteCloser) {
	done := make(chan struct{}, 2)
	closeAll := func() {
		stream.Close()
		peer.Close()
	}
	copyTo := func(dst io.WriteCloser, src io.Reader) {
		defer func() { done <- struct{}{} }()
		if _, err := io.Copy(dst, src); err != nil {
			closeAll()
			return
		}
		if hc, ok := dst.(halfCloser); ok && hc.CloseWrite() == nil {
			return
		}
		closeAll()
	}
	go copyTo(peer, buffered)
	go copyTo(stream, peer)
	<-done
	<-done
	closeAll()
}
