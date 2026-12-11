package forward

import (
	"io"
	"log/slog"
	"net"
	"runtime"
	"testing"
	"time"

	"github.com/Hexay/kubectl-udp-forward/internal/frame"
	"github.com/Hexay/kubectl-udp-forward/internal/udptest"
)

// perFlowBudget bounds what one idle UDP session may hold in the forwarder
// and the relay together. Clients that use a new source port per request (DNS
// resolvers) leave thousands of sessions idling, and the relay's share counts
// against the memory limit of the user's pod.
const perFlowBudget = 40 << 10

func TestIdleSessionsStayWithinMemoryBudget(t *testing.T) {
	if runtime.GOOS != "linux" || raceEnabled {
		t.Skip("measures the Linux relay without race detector overhead")
	}
	const flows = 300
	port := udptest.Echo(t, "udp4", "127.0.0.1:0")
	pc, err := net.ListenPacket("udp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	f := &Forwarder{
		Conn:   pc.(*net.UDPConn),
		Open:   pipeToRelay,
		Target: frame.Header{Proto: frame.UDP, Host: "127.0.0.1", Port: port},
		Idle:   time.Minute,
		Log:    slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
	serve(t, f.Serve)

	clients := make([]*net.UDPConn, flows)
	for i := range clients {
		clients[i] = dial(t, pc.LocalAddr())
	}
	before := inUse()
	for _, c := range clients {
		roundTrip(t, c, []byte("ping"))
	}
	perFlow := (inUse() - before) / flows
	t.Logf("%d bytes per idle session", perFlow)
	if perFlow > perFlowBudget {
		t.Fatalf("an idle session holds %d bytes, budget %d", perFlow, perFlowBudget)
	}
}

// inUse is live heap plus goroutine stacks after a full collection.
func inUse() int64 {
	runtime.GC()
	runtime.GC()
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	return int64(m.HeapAlloc + m.StackInuse)
}
