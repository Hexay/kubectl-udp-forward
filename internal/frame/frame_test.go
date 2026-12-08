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
	sizes := []int{0, 1, 512, 1400, 9000, readBufSize, readBufSize + 1, MaxDatagram}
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
	in := Header{Family: FamilyIPv6, Port: 5353}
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
		"version": {9, 4, 0, 53},
		"family":  {Version, 5, 0, 53},
		"port0":   {Version, 4, 0, 0},
	} {
		if _, err := ReadHeader(bytes.NewReader(raw)); err == nil {
			t.Errorf("%s: expected error", name)
		}
	}
}
