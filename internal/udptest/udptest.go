// Package udptest holds UDP helpers shared by tests.
package udptest

import (
	"net"
	"testing"
)

// Echo starts a UDP echo server on addr and returns its port.
func Echo(t testing.TB, network, addr string) uint16 {
	t.Helper()
	pc, err := net.ListenPacket(network, addr)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { pc.Close() })
	go func() {
		buf := make([]byte, 65535)
		for {
			n, from, err := pc.ReadFrom(buf)
			if err != nil {
				return
			}
			pc.WriteTo(buf[:n], from)
		}
	}()
	return uint16(pc.LocalAddr().(*net.UDPAddr).Port)
}
