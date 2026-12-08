package kube

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"strings"

	pfconst "k8s.io/apimachinery/pkg/util/portforward"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/portforward"
	"k8s.io/client-go/transport/websocket"
	"k8s.io/streaming/pkg/httpstream"
	"k8s.io/streaming/pkg/httpstream/spdy"
)

// tunnelDialer is client-go's SPDY-over-WebSocket dialer with the tunnel
// wrapped in frameConn.
type tunnelDialer struct {
	url       *url.URL
	transport http.RoundTripper
	holder    websocket.ConnectionHolder
}

func newTunnelDialer(u *url.URL, config *rest.Config) (*tunnelDialer, error) {
	transport, holder, err := websocket.RoundTripperFor(config)
	if err != nil {
		return nil, err
	}
	return &tunnelDialer{url: u, transport: transport, holder: holder}, nil
}

func (d *tunnelDialer) Dial(protocols ...string) (httpstream.Connection, string, error) {
	req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, d.url.String(), nil)
	if err != nil {
		return nil, "", err
	}
	tunneled := make([]string, len(protocols))
	for i, p := range protocols {
		tunneled[i] = pfconst.WebsocketsSPDYTunnelingPrefix + p
	}
	ws, err := websocket.Negotiate(d.transport, d.holder, req, tunneled...)
	if err != nil {
		return nil, "", err
	}
	if ws == nil {
		return nil, "", fmt.Errorf("negotiated websocket connection is nil")
	}
	protocol := strings.TrimPrefix(ws.Subprotocol(), pfconst.WebsocketsSPDYTunnelingPrefix)
	conn, err := spdy.NewClientConnectionWithPings(&frameConn{Conn: portforward.NewTunnelingConnection("client", ws)}, portforward.PingPeriod)
	return conn, protocol, err
}

const spdyHeaderLen = 8

// frameConn passes each SPDY frame to the tunnel in one Write. spdystream
// writes a frame as several small writes, and each tunnel Write is its own
// WebSocket message, TLS record and syscall. Writes arrive serialised by
// spdystream's framer lock.
type frameConn struct {
	net.Conn
	buf []byte
}

func (c *frameConn) Write(p []byte) (int, error) {
	if len(c.buf) == 0 && len(p) >= spdyHeaderLen && frameLen(p) == len(p) {
		return c.Conn.Write(p)
	}
	c.buf = append(c.buf, p...)
	for len(c.buf) >= spdyHeaderLen {
		n := frameLen(c.buf)
		if len(c.buf) < n {
			break
		}
		if _, err := c.Conn.Write(c.buf[:n]); err != nil {
			return 0, err
		}
		c.buf = c.buf[:copy(c.buf, c.buf[n:])]
	}
	return len(p), nil
}

// frameLen is the whole frame's size; data and control frames both keep a
// 24-bit payload length in header bytes 5-7.
func frameLen(h []byte) int {
	return spdyHeaderLen + (int(h[5])<<16 | int(h[6])<<8 | int(h[7]))
}
