package kube

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/portforward"
	"k8s.io/client-go/transport/spdy"
	cmdutil "k8s.io/kubectl/pkg/cmd/util"
	"k8s.io/streaming/pkg/httpstream"

	"github.com/Hexay/kubectl-udp-forward/internal/frame"
)

// PodStreams opens port-forward streams to the relay's TCP port in a pod over
// a shared connection, redialling it if it drops. Port is set once the relay
// is known to be up. Streams are opened exactly as
// kubectl port-forward opens them (client-go handleConnection).
type PodStreams struct {
	Config *rest.Config
	URL    *url.URL
	Port   int

	mu     sync.Mutex
	conn   httpstream.Connection
	nextID atomic.Int32
}

func PortForwardURL(client rest.Interface, namespace, pod string) *url.URL {
	return client.Post().Resource("pods").Namespace(namespace).Name(pod).SubResource("portforward").URL()
}

func (p *PodStreams) Close() {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.conn != nil {
		p.conn.Close()
		p.conn = nil
	}
}

// Open implements forward.Opener.
func (p *PodStreams) Open(context.Context) (io.ReadWriteCloser, error) { return p.open(p.Port) }

func (p *PodStreams) open(port int) (io.ReadWriteCloser, error) {
	conn, err := p.connection()
	if err != nil {
		return nil, err
	}
	headers := http.Header{}
	headers.Set(corev1.StreamType, corev1.StreamTypeError)
	headers.Set(corev1.PortHeader, strconv.Itoa(port))
	headers.Set(corev1.PortForwardRequestIDHeader, strconv.Itoa(int(p.nextID.Add(1))))
	errStream, err := conn.CreateStream(headers)
	if err != nil {
		return nil, fmt.Errorf("creating error stream: %w", err)
	}
	errStream.Close()
	remoteErr := make(chan string, 1)
	go func() {
		msg, _ := io.ReadAll(errStream)
		remoteErr <- string(msg)
	}()

	headers.Set(corev1.StreamType, corev1.StreamTypeData)
	data, err := conn.CreateStream(headers)
	if err != nil {
		conn.RemoveStreams(errStream)
		return nil, fmt.Errorf("creating data stream: %w", err)
	}
	return &podStream{conn: conn, data: data, errs: errStream, remoteErr: remoteErr}, nil
}

// pingTimeout bounds one Ping; a relay that is up answers in milliseconds.
const pingTimeout = 2 * time.Second

// Ping reports whether a relay answers on the pod's loopback TCP port. It is
// the fastest way to learn that a just-injected relay is up: the container
// status in the API lags the container by seconds.
func (p *PodStreams) Ping(ctx context.Context, port int) error {
	stream, err := p.open(port)
	if err != nil {
		return err
	}
	defer stream.Close()
	done := make(chan error, 1)
	go func() {
		if err := frame.WritePing(stream); err != nil {
			done <- err
			return
		}
		done <- frame.ReadStatus(stream)
	}()
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(pingTimeout):
		return errors.New("relay did not answer")
	}
}

func (p *PodStreams) connection() (httpstream.Connection, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.conn != nil {
		select {
		case <-p.conn.CloseChan():
			p.conn = nil
		default:
			return p.conn, nil
		}
	}
	dialer, err := p.dialer()
	if err != nil {
		return nil, err
	}
	conn, protocol, err := dialer.Dial(portforward.PortForwardProtocolV1Name)
	if err != nil {
		return nil, fmt.Errorf("port-forward upgrade: %w", err)
	}
	if protocol != portforward.PortForwardProtocolV1Name {
		conn.Close()
		return nil, fmt.Errorf("server negotiated %q, want %q", protocol, portforward.PortForwardProtocolV1Name)
	}
	p.conn = conn
	return conn, nil
}

// dialer mirrors kubectl's createDialer: WebSocket tunnelling first, SPDY on
// upgrade failure, honouring KUBECTL_PORT_FORWARD_WEBSOCKETS=false.
func (p *PodStreams) dialer() (httpstream.Dialer, error) {
	transport, upgrader, err := spdy.RoundTripperFor(p.Config)
	if err != nil {
		return nil, err
	}
	dialer := spdy.NewDialerForStreaming(upgrader, &http.Client{Transport: transport}, http.MethodPost, p.URL)
	if cmdutil.PortForwardWebsockets.IsDisabled() {
		return dialer, nil
	}
	tunnel, err := newTunnelDialer(p.URL, p.Config)
	if err != nil {
		return nil, err
	}
	return portforward.NewFallbackDialerForStreaming(tunnel, dialer, func(err error) bool {
		return httpstream.IsUpgradeFailure(err) || httpstream.IsHTTPSProxyError(err)
	}), nil
}

type podStream struct {
	conn      httpstream.Connection
	data      httpstream.Stream
	errs      httpstream.Stream
	remoteErr chan string
	closeOnce sync.Once
	// delivered is owned by the reading goroutine
	delivered bool
}

func (s *podStream) Write(b []byte) (int, error) { return s.data.Write(b) }

// Read surfaces the kubelet/runtime error (e.g. relay port refused) instead of
// a bare EOF when the data stream ends because of one. The error arrives on
// another stream, so it can trail the EOF; a stream that never delivered data
// waits a moment for it. One that did has ended normally and does not wait,
// or every TCP connection would close a second late.
func (s *podStream) Read(b []byte) (int, error) {
	n, err := s.data.Read(b)
	if n > 0 {
		s.delivered = true
	}
	if err == nil {
		return n, nil
	}
	grace := time.Second
	if s.delivered {
		grace = 0
	}
	select {
	case msg := <-s.remoteErr:
		if msg != "" {
			return n, fmt.Errorf("pod: %s", msg)
		}
	case <-time.After(grace):
	}
	return n, err
}

func (s *podStream) Close() error {
	s.closeOnce.Do(func() {
		s.data.Reset()
		s.conn.RemoveStreams(s.data, s.errs)
	})
	return nil
}
