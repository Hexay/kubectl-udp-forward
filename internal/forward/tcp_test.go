package forward

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"net"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Hexay/kubectl-udp-forward/internal/frame"
	"github.com/Hexay/kubectl-udp-forward/internal/relay"
)

type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

func pipeToRelay(context.Context) (io.ReadWriteCloser, error) {
	client, server := net.Pipe()
	go relay.Handle(server)
	return client, nil
}

func serve(t *testing.T, s func(context.Context) error) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- s(ctx) }()
	t.Cleanup(func() {
		cancel()
		if err := <-done; err != nil {
			t.Errorf("Serve: %v", err)
		}
	})
}

// closedPort returns a loopback port of the given network with no listener.
func closedPort(t *testing.T, network string) uint16 {
	t.Helper()
	if network == "tcp4" {
		ln, err := net.Listen(network, "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		defer ln.Close()
		return uint16(ln.Addr().(*net.TCPAddr).Port)
	}
	pc, err := net.ListenPacket(network, "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer pc.Close()
	return uint16(pc.LocalAddr().(*net.UDPAddr).Port)
}

func startTCP(t *testing.T, target uint16, logs io.Writer) net.Addr {
	t.Helper()
	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	f := &TCPForwarder{
		Listener: ln,
		Open:     pipeToRelay,
		Target:   frame.Header{Proto: frame.TCP, Host: "127.0.0.1", Port: target},
		Log:      slog.New(slog.NewTextHandler(logs, nil)),
	}
	serve(t, f.Serve)
	return ln.Addr()
}

func TestTCPConnectionsAreRelayed(t *testing.T) {
	echo, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { echo.Close() })
	go func() {
		for {
			c, err := echo.Accept()
			if err != nil {
				return
			}
			go func() {
				defer c.Close()
				io.Copy(c, c)
			}()
		}
	}()
	addr := startTCP(t, uint16(echo.Addr().(*net.TCPAddr).Port), io.Discard)

	for _, payload := range []string{"first", strings.Repeat("second ", 30000)} {
		c, err := net.Dial("tcp4", addr.String())
		if err != nil {
			t.Fatal(err)
		}
		go c.Write([]byte(payload))
		got := make([]byte, len(payload))
		c.SetReadDeadline(time.Now().Add(3 * time.Second))
		if _, err := io.ReadFull(c, got); err != nil || string(got) != payload {
			t.Fatalf("echo of %d bytes: %v", len(payload), err)
		}
		c.Close()
	}
}

func TestTCPDialFailureClosesConnection(t *testing.T) {
	var logs syncBuffer
	addr := startTCP(t, closedPort(t, "tcp4"), &logs)
	c, err := net.Dial("tcp4", addr.String())
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	c.SetReadDeadline(time.Now().Add(15 * time.Second))
	if n, err := c.Read(make([]byte, 1)); err == nil {
		t.Fatalf("read %d bytes from a connection whose target refused", n)
	}
	deadline := time.Now().Add(2 * time.Second)
	for !strings.Contains(logs.String(), "tcp connection failed") {
		if time.Now().After(deadline) {
			t.Fatalf("no failure logged: %q", logs.String())
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestUnreachableUDPPortIsReportedOnce(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("the relay only runs on Linux; other kernels report a closed UDP port differently")
	}
	pc, err := net.ListenPacket("udp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	var logs syncBuffer
	f := &Forwarder{
		Conn:   pc.(*net.UDPConn),
		Open:   pipeToRelay,
		Target: frame.Header{Proto: frame.UDP, Host: "127.0.0.1", Port: closedPort(t, "udp4")},
		Idle:   time.Minute,
		Log:    slog.New(slog.NewTextHandler(&logs, nil)),
	}
	serve(t, f.Serve)
	c := dial(t, pc.LocalAddr())
	deadline := time.Now().Add(3 * time.Second)
	for !strings.Contains(logs.String(), "nothing is listening") {
		if time.Now().After(deadline) {
			t.Fatalf("no warning logged: %q", logs.String())
		}
		c.Write([]byte("ping"))
		time.Sleep(20 * time.Millisecond)
	}
	for range 5 {
		c.Write([]byte("ping"))
	}
	time.Sleep(100 * time.Millisecond)
	if n := strings.Count(logs.String(), "nothing is listening"); n != 1 {
		t.Fatalf("warned %d times, want 1", n)
	}
}
