package relay

import (
	"bytes"
	"errors"
	"io"
	"net"
	"runtime"
	"strconv"
	"testing"
	"time"

	"github.com/Hexay/kubectl-udp-forward/internal/frame"
	"github.com/Hexay/kubectl-udp-forward/internal/udptest"
)

// open starts Handle on one end of a pipe and sends h on the other.
func open(t *testing.T, h frame.Header) (net.Conn, *frame.Reader, chan error) {
	t.Helper()
	client, server := net.Pipe()
	t.Cleanup(func() { client.Close() })
	errc := make(chan error, 1)
	go func() { errc <- Handle(server) }()
	if err := frame.WriteHeader(client, h); err != nil {
		t.Fatal(err)
	}
	return client, frame.NewReader(client), errc
}

func waitHandle(t *testing.T, errc chan error) error {
	t.Helper()
	select {
	case err := <-errc:
		return err
	case <-time.After(3 * time.Second):
		t.Fatal("Handle did not return")
		return nil
	}
}

func TestHandleEchoesThroughLoopback(t *testing.T) {
	port := udptest.Echo(t, "udp4", "127.0.0.1:0")
	client, in, errc := open(t, frame.Header{Proto: frame.UDP, Host: "127.0.0.1", Port: port})
	if err := in.Status(); err != nil {
		t.Fatal(err)
	}
	for _, n := range []int{0, 1, 1400, 9000, 60000} {
		want := bytes.Repeat([]byte{'x'}, n)
		buf := make([]byte, frame.LenSize+n)
		copy(buf[frame.LenSize:], want)
		go client.Write(frame.Encode(buf, n))
		got, err := in.Next()
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("size %d: got %d bytes", n, len(got))
		}
	}
	client.Close()
	if err := waitHandle(t, errc); err != nil {
		t.Fatalf("Handle: %v", err)
	}
}

func TestHandleReportsUnreachablePort(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("the relay only runs on Linux; other kernels report a closed UDP port differently")
	}
	pc, err := net.ListenPacket("udp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := uint16(pc.LocalAddr().(*net.UDPAddr).Port)
	pc.Close()

	client, in, _ := open(t, frame.Header{Proto: frame.UDP, Host: "127.0.0.1", Port: port})
	if err := in.Status(); err != nil {
		t.Fatal(err)
	}
	go client.Write(frame.Encode(make([]byte, frame.LenSize+1), 1))
	client.SetReadDeadline(time.Now().Add(3 * time.Second))
	if _, err := in.Next(); !errors.Is(err, frame.ErrUnreachable) {
		t.Fatalf("got %v, want ErrUnreachable", err)
	}

	// the flow survives: once something listens, datagrams get through
	udptest.Echo(t, "udp4", net.JoinHostPort("127.0.0.1", strconv.Itoa(int(port))))
	buf := make([]byte, frame.LenSize+2)
	copy(buf[frame.LenSize:], "hi")
	go client.Write(frame.Encode(buf, 2))
	if p, err := in.Next(); err != nil || string(p) != "hi" {
		t.Fatalf("after listener appeared: got %q %v", p, err)
	}
}

func TestHandleAnswersPingAndHoldsTheFlow(t *testing.T) {
	client, server := net.Pipe()
	errc := make(chan error, 1)
	go func() { errc <- Handle(server) }()
	if err := frame.WritePing(client); err != nil {
		t.Fatal(err)
	}
	if err := frame.ReadStatus(client); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-errc:
		t.Fatalf("Handle returned with the flow open: %v", err)
	case <-time.After(50 * time.Millisecond):
	}
	client.Close()
	if err := waitHandle(t, errc); err != nil {
		t.Fatalf("Handle: %v", err)
	}
}

func TestHandleTCP(t *testing.T) {
	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	go func() {
		c, err := ln.Accept()
		if err != nil {
			return
		}
		defer c.Close()
		io.Copy(c, c)
	}()
	port := uint16(ln.Addr().(*net.TCPAddr).Port)
	client, in, errc := open(t, frame.Header{Proto: frame.TCP, Host: "127.0.0.1", Port: port})
	if err := in.Status(); err != nil {
		t.Fatal(err)
	}
	// the client sends in frames, half-closes with an empty one, and still
	// gets the whole echo and the server's own end mark
	want := bytes.Repeat([]byte("stream "), 20000)
	go func() {
		for rest := want; len(rest) > 0; {
			n := min(len(rest), 9000)
			buf := make([]byte, frame.LenSize+n)
			copy(buf[frame.LenSize:], rest[:n])
			client.Write(frame.Encode(buf, n))
			rest = rest[n:]
		}
		client.Write([]byte{0, 0})
	}()
	var got []byte
	for {
		p, err := in.Next()
		if err != nil {
			t.Fatalf("after %d bytes: %v", len(got), err)
		}
		if len(p) == 0 {
			break
		}
		got = append(got, p...)
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("echoed %d bytes, want %d", len(got), len(want))
	}
	if err := waitHandle(t, errc); err != nil {
		t.Fatalf("Handle: %v", err)
	}
}

func TestHandleReportsDialFailure(t *testing.T) {
	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := uint16(ln.Addr().(*net.TCPAddr).Port)
	ln.Close()

	_, in, errc := open(t, frame.Header{Proto: frame.TCP, Host: "127.0.0.1", Port: port})
	var remote frame.RemoteError
	if err := in.Status(); !errors.As(err, &remote) {
		t.Fatalf("got %v, want a RemoteError", err)
	}
	if err := waitHandle(t, errc); err == nil {
		t.Fatal("Handle: expected the dial error")
	}
}
