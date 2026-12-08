// udpbench is the cluster benchmark's echo server and load generator.
//
//	udpbench echo -listen 127.0.0.1:5300
//	udpbench load -target 127.0.0.1:15300 -peers 8 -window 16 -size 1400 -duration 20s
//
// load keeps `window` datagrams in flight per peer (closed loop) and reports
// throughput, loss and round-trip percentiles as one line of JSON.
package main

import (
	"encoding/binary"
	"encoding/json"
	"flag"
	"fmt"
	"net"
	"os"
	"slices"
	"sync"
	"time"
)

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: udpbench echo|load [flags]")
		os.Exit(2)
	}
	var err error
	switch os.Args[1] {
	case "echo":
		err = echo(os.Args[2:])
	case "load":
		err = load(os.Args[2:])
	default:
		err = fmt.Errorf("unknown mode %q", os.Args[1])
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func echo(args []string) error {
	fs := flag.NewFlagSet("echo", flag.ExitOnError)
	listen := fs.String("listen", "127.0.0.1:5300", "UDP address")
	fs.Parse(args)
	pc, err := net.ListenPacket("udp", *listen)
	if err != nil {
		return err
	}
	buf := make([]byte, 65535)
	for {
		n, from, err := pc.ReadFrom(buf)
		if err != nil {
			return err
		}
		pc.WriteTo(buf[:n], from)
	}
}

type result struct {
	Peers, Window, Size int
	Sent, Received      int64
	PPS, MBps, LossPct  float64
	P50us, P99us        int64
}

func load(args []string) error {
	fs := flag.NewFlagSet("load", flag.ExitOnError)
	target := fs.String("target", "127.0.0.1:15300", "forwarded local UDP address")
	peers := fs.Int("peers", 1, "concurrent UDP sockets (sessions)")
	window := fs.Int("window", 1, "datagrams in flight per peer")
	size := fs.Int("size", 64, "payload bytes (>= 8)")
	duration := fs.Duration("duration", 10*time.Second, "measurement time")
	timeout := fs.Duration("timeout", time.Second, "treat a datagram as lost after this")
	fs.Parse(args)
	if *size < 8 {
		return fmt.Errorf("size must be >= 8")
	}
	addr, err := net.ResolveUDPAddr("udp", *target)
	if err != nil {
		return err
	}

	var (
		mu       sync.Mutex
		rtts     []int64
		sent     int64
		received int64
		wg       sync.WaitGroup
	)
	end := time.Now().Add(*duration)
	for range *peers {
		c, err := net.DialUDP("udp", nil, addr)
		if err != nil {
			return err
		}
		defer c.Close()
		wg.Go(func() {
			s, r, lat := peer(c, *window, *size, end, *timeout)
			mu.Lock()
			sent += s
			received += r
			rtts = append(rtts, lat...)
			mu.Unlock()
		})
	}
	wg.Wait()

	slices.Sort(rtts)
	pct := func(p float64) int64 {
		if len(rtts) == 0 {
			return 0
		}
		return rtts[int(p*float64(len(rtts)-1))] / 1000
	}
	secs := duration.Seconds()
	res := result{
		Peers: *peers, Window: *window, Size: *size,
		Sent: sent, Received: received,
		PPS: float64(received) / secs, MBps: float64(received) * float64(*size) / secs / 1e6,
		P50us: pct(0.5), P99us: pct(0.99),
	}
	if sent > 0 {
		res.LossPct = 100 * float64(sent-received) / float64(sent)
	}
	return json.NewEncoder(os.Stdout).Encode(res)
}

// peer runs one closed-loop socket. Each datagram carries its send time so
// replies need no bookkeeping; a read timeout refills the window.
func peer(c *net.UDPConn, window, size int, end time.Time, timeout time.Duration) (sent, received int64, rtts []int64) {
	out := make([]byte, size)
	in := make([]byte, 65535)
	send := func() bool {
		binary.BigEndian.PutUint64(out, uint64(time.Now().UnixNano()))
		if _, err := c.Write(out); err != nil {
			return false
		}
		sent++
		return true
	}
	inflight := 0
	for ; inflight < window && send(); inflight++ {
	}
	for time.Now().Before(end) {
		c.SetReadDeadline(time.Now().Add(timeout))
		n, err := c.Read(in)
		if err != nil {
			inflight = 0
			for ; inflight < window && send(); inflight++ {
			}
			continue
		}
		if n >= 8 {
			rtts = append(rtts, time.Now().UnixNano()-int64(binary.BigEndian.Uint64(in)))
			received++
		}
		send()
	}
	return sent, received, rtts
}
