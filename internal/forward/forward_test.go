package forward

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log/slog"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Hexay/kubectl-udp-forward/internal/frame"
	"github.com/Hexay/kubectl-udp-forward/internal/relay"
	"github.com/Hexay/kubectl-udp-forward/internal/udptest"
)

// startForwarder wires a Forwarder to an in-process relay over net.Pipe, so the
// whole data path except Kubernetes runs: client UDP -> forwarder -> relay -> echo.
func startForwarder(t *testing.T, idle time.Duration) (addr net.Addr, opens *atomic.Int32) {
	t.Helper()
	port := udptest.Echo(t, "udp4", "127.0.0.1:0")
	pc, err := net.ListenPacket("udp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	opens = new(atomic.Int32)
	f := &Forwarder{
		Conn:   pc.(*net.UDPConn),
		Target: frame.Header{Proto: frame.UDP, Host: "127.0.0.1", Port: port},
		Idle:   idle,
		Log:    slog.New(slog.NewTextHandler(io.Discard, nil)),
		Open: func(context.Context) (io.ReadWriteCloser, error) {
			opens.Add(1)
			client, server := net.Pipe()
			go relay.Handle(server)
			return client, nil
		},
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- f.Serve(ctx) }()
	t.Cleanup(func() {
		cancel()
		if err := <-done; err != nil {
			t.Errorf("Serve: %v", err)
		}
	})
	return pc.LocalAddr(), opens
}

func dial(t *testing.T, addr net.Addr) *net.UDPConn {
	t.Helper()
	c, err := net.DialUDP("udp4", nil, addr.(*net.UDPAddr))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	return c
}

func roundTrip(t *testing.T, c *net.UDPConn, payload []byte) {
	t.Helper()
	if _, err := c.Write(payload); err != nil {
		t.Fatal(err)
	}
	c.SetReadDeadline(time.Now().Add(2 * time.Second))
	buf := make([]byte, frame.MaxDatagram)
	n, err := c.Read(buf)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(buf[:n], payload) {
		t.Fatalf("got %d bytes, want %d", n, len(payload))
	}
}

func TestTwoPeersKeepBoundariesAndSessions(t *testing.T) {
	addr, opens := startForwarder(t, time.Minute)
	a, b := dial(t, addr), dial(t, addr)
	for _, n := range []int{1, 512, 1400, 9000, 0, 60000} {
		roundTrip(t, a, bytes.Repeat([]byte{'a'}, n))
		roundTrip(t, b, bytes.Repeat([]byte{'b'}, n))
	}
	if got := opens.Load(); got != 2 {
		t.Fatalf("opened %d streams, want one per peer (2)", got)
	}
}

// A burst travels in batches at every hop; none may be lost or reordered.
func TestBurstArrivesWholeAndInOrder(t *testing.T) {
	addr, _ := startForwarder(t, time.Minute)
	c := dial(t, addr)
	const burst = 200
	for i := range burst {
		if _, err := c.Write(fmt.Appendf(nil, "%03d %s", i, bytes.Repeat([]byte{'x'}, i))); err != nil {
			t.Fatal(err)
		}
	}
	buf := make([]byte, 1024)
	for i := range burst {
		c.SetReadDeadline(time.Now().Add(3 * time.Second))
		n, err := c.Read(buf)
		if want := fmt.Sprintf("%03d ", i); err != nil || n != len(want)+i || string(buf[:len(want)]) != want {
			t.Fatalf("reply %d: got %d bytes %q, %v", i, n, buf[:min(n, 4)], err)
		}
	}
}

func TestIdleSessionIsReopened(t *testing.T) {
	addr, opens := startForwarder(t, 100*time.Millisecond)
	c := dial(t, addr)
	roundTrip(t, c, []byte("first"))
	time.Sleep(400 * time.Millisecond)
	roundTrip(t, c, []byte("second"))
	if got := opens.Load(); got != 2 {
		t.Fatalf("opened %d streams, want 2 after idle eviction", got)
	}
}
