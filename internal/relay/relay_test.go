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
	buf := make([]byte, frame.MaxDatagram)
	for _, n := range []int{0, 1, 1400, 9000, 60000} {
		want := bytes.Repeat([]byte{'x'}, n)
		go frame.WriteDatagram(client, want)
		got, err := frame.ReadDatagram(client, buf)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(buf[:got], want) {
			t.Fatalf("size %d: got %d bytes", n, got)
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
