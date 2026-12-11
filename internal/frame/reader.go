package frame

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
)

const (
	// A Reader starts with a buffer that fits an MTU-sized datagram, so an
	// idle flow costs little, and grows it to maxBuf while reads keep filling
	// it, so a busy flow takes many frames per read.
	startBuf = 2048
	maxBuf   = 32 << 10
)

// Reader yields datagrams from a framed stream without copying them.
type Reader struct {
	src  io.Reader
	buf  []byte
	r, w int
	// full records that the last read filled the buffer: more was waiting.
	full bool
}

// NewReader wraps r. Everything after it must be read through the Reader,
// which buffers ahead.
func NewReader(r io.Reader) *Reader { return &Reader{src: r} }

func (r *Reader) Header() (Header, error) { return ReadHeader(r) }

func (r *Reader) Status() error { return ReadStatus(r) }

// Raw is the unframed byte stream of a TCP flow.
func (r *Reader) Raw() io.Reader { return r }

// Read drains the buffer, then reads through it for small p and straight
// from the source for large p.
func (r *Reader) Read(p []byte) (int, error) {
	if r.r == r.w {
		if len(p) >= startBuf {
			return r.src.Read(p)
		}
		if err := r.fill(1); err != nil {
			return 0, err
		}
	}
	n := copy(p, r.buf[r.r:r.w])
	r.r += n
	return n, nil
}

// fill buffers at least n unread bytes. It returns io.EOF only when the
// stream ended with nothing unread.
func (r *Reader) fill(n int) error {
	if r.w-r.r >= n {
		return nil
	}
	size := len(r.buf)
	switch {
	case size == 0:
		size = startBuf
	case r.full && size < maxBuf:
		size *= 2
	}
	size = max(size, n)
	if size != len(r.buf) {
		grown := make([]byte, size)
		r.w = copy(grown, r.buf[r.r:r.w])
		r.buf, r.r = grown, 0
	} else if r.r > 0 {
		r.w = copy(r.buf, r.buf[r.r:r.w])
		r.r = 0
	}
	for r.w < n {
		m, err := r.src.Read(r.buf[r.w:])
		r.w += m
		if err != nil && r.w < n {
			if errors.Is(err, io.EOF) && r.w > 0 {
				err = io.ErrUnexpectedEOF
			}
			return err
		}
	}
	r.full = r.w == len(r.buf)
	return nil
}

// Next returns the next datagram. The slice is valid until the next call.
// A stream that ends between frames returns io.EOF. ErrUnreachable is not
// fatal: call Next again.
func (r *Reader) Next() ([]byte, error) {
	if err := r.fill(LenSize); err != nil {
		return nil, err
	}
	n := int(binary.BigEndian.Uint16(r.buf[r.r:]))
	if n > MaxDatagram {
		return nil, r.control(n)
	}
	if err := r.fill(LenSize + n); err != nil {
		return nil, unexpected(err)
	}
	p := r.buf[r.r+LenSize : r.r+LenSize+n]
	r.r += LenSize + n
	return p, nil
}

// NextBuffered returns the next datagram if it is already buffered whole, so
// it never blocks. Datagrams it returned stay valid until the next call to
// Next, which lets a caller gather a batch.
func (r *Reader) NextBuffered() ([]byte, bool) {
	if r.w-r.r < LenSize {
		return nil, false
	}
	n := int(binary.BigEndian.Uint16(r.buf[r.r:]))
	if n > MaxDatagram || r.w-r.r < LenSize+n {
		return nil, false
	}
	p := r.buf[r.r+LenSize : r.r+LenSize+n]
	r.r += LenSize + n
	return p, true
}

func (r *Reader) control(length int) error {
	if length != controlLen {
		return fmt.Errorf("invalid frame length %d", length)
	}
	if err := r.fill(LenSize + 1); err != nil {
		return unexpected(err)
	}
	code := r.buf[r.r+LenSize]
	r.r += LenSize + 1
	if code != ctrlUnreachable {
		return fmt.Errorf("unknown control frame %d", code)
	}
	return ErrUnreachable
}

func unexpected(err error) error {
	if errors.Is(err, io.EOF) {
		return io.ErrUnexpectedEOF
	}
	return err
}
