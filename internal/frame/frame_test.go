package frame

import (
	"bytes"
	"errors"
	"io"
	"testing"
)

func frameOf(p []byte) []byte {
	buf := make([]byte, LenSize+len(p))
	copy(buf[LenSize:], p)
	return Encode(buf, len(p))
}

func TestDatagramRoundTrip(t *testing.T) {
	var b bytes.Buffer
	sizes := []int{0, 1, 512, 1400, startBuf - LenSize, startBuf, 9000, maxBuf, maxBuf + 1, 3, MaxDatagram, 1400}
	for _, n := range sizes {
		b.Write(frameOf(bytes.Repeat([]byte{byte(n)}, n)))
	}
	r := NewReader(&b)
	for _, want := range sizes {
		p, err := r.Next()
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(p, bytes.Repeat([]byte{byte(want)}, want)) {
			t.Fatalf("got %d bytes, want %d", len(p), want)
		}
	}
	if _, err := r.Next(); err != io.EOF {
		t.Fatalf("clean end: got %v, want EOF", err)
	}
}

func TestTruncatedFrame(t *testing.T) {
	for name, raw := range map[string][]byte{
		"payload": {0, 5, 'a'},
		"length":  {0},
	} {
		_, err := NewReader(bytes.NewReader(raw)).Next()
		if !errors.Is(err, io.ErrUnexpectedEOF) {
			t.Errorf("%s: got %v", name, err)
		}
	}
}

func TestHeaderThroughReader(t *testing.T) {
	var b bytes.Buffer
	in := Header{Proto: TCP, Host: "kube-dns.kube-system", Port: 5353}
	if err := WriteHeader(&b, in); err != nil {
		t.Fatal(err)
	}
	b.Write(frameOf([]byte("hi")))
	r := NewReader(&b)
	out, err := r.Header()
	if err != nil || out != in {
		t.Fatalf("got %+v %v", out, err)
	}
	if p, err := r.Next(); err != nil || string(p) != "hi" {
		t.Fatalf("got %q %v", p, err)
	}
	for name, raw := range map[string][]byte{
		"version":   {9, 1, 0, 53, 1, 'h'},
		"proto":     {Version, 5, 0, 53, 1, 'h'},
		"port0":     {Version, 1, 0, 0, 1, 'h'},
		"no host":   {Version, 1, 0, 53, 0},
		"truncated": {Version, 1, 0, 53, 4, 'h'},
	} {
		if _, err := ReadHeader(bytes.NewReader(raw)); err == nil {
			t.Errorf("%s: expected error", name)
		}
	}
	if err := WriteHeader(io.Discard, Header{Proto: UDP, Port: 53}); err == nil {
		t.Error("empty host: expected error")
	}
}

func TestStatusThenFrames(t *testing.T) {
	var b bytes.Buffer
	WriteStatus(&b, nil)
	b.Write(frameOf([]byte("a")))
	b.Write(Unreachable)
	b.Write(frameOf([]byte("b")))
	r := NewReader(&b)
	if err := r.Status(); err != nil {
		t.Fatal(err)
	}
	if p, err := r.Next(); err != nil || string(p) != "a" {
		t.Fatalf("got %q %v", p, err)
	}
	if _, err := r.Next(); !errors.Is(err, ErrUnreachable) {
		t.Fatalf("got %v, want ErrUnreachable", err)
	}
	if p, err := r.Next(); err != nil || string(p) != "b" {
		t.Fatalf("after control frame: got %q %v", p, err)
	}

	b.Reset()
	WriteStatus(&b, errors.New("lookup nope: no such host"))
	var remote RemoteError
	if err := NewReader(&b).Status(); !errors.As(err, &remote) || remote != "lookup nope: no such host" {
		t.Fatalf("got %v", err)
	}
}
