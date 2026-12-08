package relay

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"net"
	"testing"
	"time"

	"github.com/Hexay/kubectl-udp-forward/internal/frame"
	"github.com/Hexay/kubectl-udp-forward/internal/udptest"
)

func TestHandleEchoesThroughLoopback(t *testing.T) {
	port := udptest.Echo(t, "udp4", "127.0.0.1:0")
	client, server := net.Pipe()
	errc := make(chan error, 1)
	go func() { errc <- Handle(server) }()

	if err := frame.WriteHeader(client, frame.Header{Family: frame.FamilyIPv4, Port: port}); err != nil {
		t.Fatal(err)
	}
	in := frame.NewReader(client)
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
	select {
	case err := <-errc:
		if err != nil {
			t.Fatalf("Handle: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Handle did not return after client closed")
	}
}

func TestServeExitsWhenIdle(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	r := &Relay{Listener: ln, IdleExit: 50 * time.Millisecond, Log: slog.New(slog.NewTextHandler(io.Discard, nil))}
	done := make(chan error, 1)
	go func() { done <- r.Serve(context.Background()) }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("relay did not exit when idle")
	}
}

func TestServeAcceptsWhileDraining(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	r := &Relay{Listener: ln, Drain: 300 * time.Millisecond, Log: slog.New(slog.NewTextHandler(io.Discard, nil))}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- r.Serve(ctx) }()
	cancel()

	// a flow opened after the signal holds the relay up past the drain window
	c, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatalf("dial while draining: %v", err)
	}
	select {
	case <-done:
		t.Fatal("relay exited with a flow open")
	case <-time.After(600 * time.Millisecond):
	}
	c.Close()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("relay did not exit after draining")
	}
}
