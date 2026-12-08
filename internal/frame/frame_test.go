package frame

import (
	"bytes"
	"errors"
	"io"
	"testing"
)

func TestDatagramRoundTrip(t *testing.T) {
	var b bytes.Buffer
	sizes := []int{0, 1, 512, 1400, 9000, MaxDatagram}
	for _, n := range sizes {
		if err := WriteDatagram(&b, bytes.Repeat([]byte{byte(n)}, n)); err != nil {
			t.Fatal(err)
		}
	}
	buf := make([]byte, MaxDatagram)
	for _, want := range sizes {
		n, err := ReadDatagram(&b, buf)
		if err != nil {
			t.Fatal(err)
		}
		if n != want || !bytes.Equal(buf[:n], bytes.Repeat([]byte{byte(want)}, want)) {
			t.Fatalf("got %d bytes, want %d", n, want)
		}
	}
	if _, err := ReadDatagram(&b, buf); err != io.EOF {
		t.Fatalf("clean end: got %v, want EOF", err)
	}
}

func TestDatagramTooLarge(t *testing.T) {
	if err := WriteDatagram(io.Discard, make([]byte, MaxDatagram+1)); err == nil {
		t.Fatal("expected error")
	}
}

func TestTruncatedFrame(t *testing.T) {
	_, err := ReadDatagram(bytes.NewReader([]byte{0, 5, 'a'}), make([]byte, MaxDatagram))
	if !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("got %v", err)
	}
}

func TestHeader(t *testing.T) {
	var b bytes.Buffer
	in := Header{Family: FamilyIPv6, Port: 5353}
	if err := WriteHeader(&b, in); err != nil {
		t.Fatal(err)
	}
	out, err := ReadHeader(&b)
	if err != nil || out != in {
		t.Fatalf("got %+v %v", out, err)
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
