package batch

import (
	"fmt"
	"net"
	"net/netip"
	"testing"
	"time"
)

func TestFlushDeliversEveryDatagramInOrder(t *testing.T) {
	for _, loopback := range []string{"127.0.0.1", "::1"} {
		t.Run(loopback, func(t *testing.T) {
			rx, err := net.ListenPacket("udp", net.JoinHostPort(loopback, "0"))
			if err != nil {
				t.Skipf("no %s: %v", loopback, err)
			}
			defer rx.Close()
			tx, err := net.ListenPacket("udp", net.JoinHostPort(loopback, "0"))
			if err != nil {
				t.Fatal(err)
			}
			defer tx.Close()
			connected, err := net.DialUDP("udp", nil, rx.LocalAddr().(*net.UDPAddr))
			if err != nil {
				t.Fatal(err)
			}
			defer connected.Close()

			senders := map[string]*Sender{
				"addressed": NewSender(tx.(*net.UDPConn), rx.LocalAddr().(*net.UDPAddr).AddrPort()),
				"connected": NewSender(connected, netip.AddrPort{}),
			}
			for name, s := range senders {
				for round := range 2 {
					for i := range Max {
						s.Add(fmt.Appendf(nil, "%s %d %d", name, round, i))
					}
					if err := s.Flush(); err != nil {
						t.Fatalf("%s: %v", name, err)
					}
					if s.Len() != 0 {
						t.Fatalf("%s: %d left after Flush", name, s.Len())
					}
					buf := make([]byte, 64)
					for i := range Max {
						rx.SetReadDeadline(time.Now().Add(2 * time.Second))
						n, _, err := rx.ReadFrom(buf)
						want := fmt.Sprintf("%s %d %d", name, round, i)
						if err != nil || string(buf[:n]) != want {
							t.Fatalf("got %q %v, want %q", buf[:n], err, want)
						}
					}
				}
			}
		})
	}
}
