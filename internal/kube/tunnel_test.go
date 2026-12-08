package kube

import (
	"bytes"
	"io"
	"net"
	"net/http"
	"testing"

	"github.com/moby/spdystream/spdy"
)

type recordConn struct {
	net.Conn
	writes [][]byte
}

func (r *recordConn) Write(p []byte) (int, error) {
	r.writes = append(r.writes, bytes.Clone(p))
	return len(p), nil
}

func TestFrameConnWritesWholeFrames(t *testing.T) {
	rec := &recordConn{}
	fc := &frameConn{Conn: rec}
	framer, err := spdy.NewFramer(fc, bytes.NewReader(nil))
	if err != nil {
		t.Fatal(err)
	}
	frames := []spdy.Frame{
		&spdy.SynStreamFrame{StreamId: 1, Headers: http.Header{"Port": {"5300"}}},
		&spdy.DataFrame{StreamId: 1, Data: bytes.Repeat([]byte{7}, 1400)},
		&spdy.DataFrame{StreamId: 1, Flags: spdy.DataFlagFin},
		&spdy.PingFrame{Id: 3},
		&spdy.DataFrame{StreamId: 3, Data: bytes.Repeat([]byte{9}, 70000)},
	}
	for _, f := range frames {
		if err := framer.WriteFrame(f); err != nil {
			t.Fatal(err)
		}
	}
	if len(rec.writes) != len(frames) {
		t.Fatalf("%d underlying writes for %d frames", len(rec.writes), len(frames))
	}
	if len(fc.buf) != 0 {
		t.Fatalf("%d bytes left buffered", len(fc.buf))
	}
	// the writes must still decode as the same frames
	reader, err := spdy.NewFramer(io.Discard, bytes.NewReader(bytes.Join(rec.writes, nil)))
	if err != nil {
		t.Fatal(err)
	}
	for i := range frames {
		if _, err := reader.ReadFrame(); err != nil {
			t.Fatalf("frame %d: %v", i, err)
		}
	}
}
