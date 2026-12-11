package forward

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/Hexay/kubectl-udp-forward/internal/frame"
	"github.com/Hexay/kubectl-udp-forward/internal/relay"
	"github.com/Hexay/kubectl-udp-forward/internal/udptest"
)

// BenchmarkPath measures our code alone: client UDP -> Forwarder -> loopback
// TCP -> relay -> UDP echo and back, with `peers` concurrent ping-pong
// clients. Each op is one datagram round trip.
func BenchmarkPath(b *testing.B) {
	for _, size := range []int{64, 1400, 8000} {
		for _, peers := range []int{1, 8} {
			b.Run(fmt.Sprintf("size=%d/peers=%d", size, peers), func(b *testing.B) {
				benchPath(b, size, peers)
			})
		}
	}
}

func benchPath(b *testing.B, size, peers int) {
	echo := udptest.Echo(b, "udp4", "127.0.0.1:0")
	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		b.Fatal(err)
	}
	quiet := slog.New(slog.NewTextHandler(io.Discard, nil))
	r := &relay.Relay{Listener: ln, Log: quiet}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go r.Serve(ctx)

	pc, err := net.ListenPacket("udp4", "127.0.0.1:0")
	if err != nil {
		b.Fatal(err)
	}
	f := &Forwarder{
		Conn:   pc.(*net.UDPConn),
		Target: frame.Header{Proto: frame.UDP, Host: "127.0.0.1", Port: echo},
		Idle:   time.Minute,
		Log:    quiet,
		Open: func(context.Context) (io.ReadWriteCloser, error) {
			return net.Dial("tcp4", ln.Addr().String())
		},
	}
	go f.Serve(ctx)

	conns := make([]*net.UDPConn, peers)
	payload := make([]byte, size)
	for i := range conns {
		c, err := net.DialUDP("udp4", nil, pc.LocalAddr().(*net.UDPAddr))
		if err != nil {
			b.Fatal(err)
		}
		defer c.Close()
		conns[i] = c
		warmUp(b, c, payload) // open the session outside the timed region
	}

	b.SetBytes(int64(size))
	b.ReportAllocs()
	b.ResetTimer()
	var wg sync.WaitGroup
	per := b.N / peers
	for _, c := range conns {
		wg.Go(func() {
			buf := make([]byte, frame.MaxDatagram)
			for range per {
				c.SetReadDeadline(time.Now().Add(5 * time.Second))
				if _, err := c.Write(payload); err != nil {
					b.Error(err)
					return
				}
				if _, err := c.Read(buf); err != nil {
					b.Error(err)
					return
				}
			}
		})
	}
	wg.Wait()
}

func warmUp(tb testing.TB, c *net.UDPConn, payload []byte) {
	tb.Helper()
	c.SetReadDeadline(time.Now().Add(5 * time.Second))
	if _, err := c.Write(payload); err != nil {
		tb.Fatal(err)
	}
	if _, err := c.Read(make([]byte, frame.MaxDatagram)); err != nil {
		tb.Fatal(err)
	}
}
