// udp-forward-relay runs inside the target pod as an ephemeral container.
// It imports nothing from client-go: its memory counts against the user's pod.
package main

import (
	"context"
	"flag"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/Hexay/kubectl-udp-forward/internal/relay"
)

func main() {
	listen := flag.String("listen", "127.0.0.1:0", "TCP address to accept framed flows on")
	idleExit := flag.Duration("idle-exit", 10*time.Minute, "exit after this long with no flows (0 = never)")
	drain := flag.Duration("drain", 5*time.Second, "after SIGTERM, exit once there have been no flows for this long")
	flag.Parse()

	log := slog.New(slog.NewTextHandler(os.Stderr, nil))
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	ln, err := net.Listen("tcp", *listen)
	if err != nil {
		log.Error("listen", "err", err)
		os.Exit(1)
	}
	log.Info("relay listening", "addr", ln.Addr().String(), "idle_exit", *idleExit)
	if err := (&relay.Relay{Listener: ln, IdleExit: *idleExit, Drain: *drain, Log: log}).Serve(ctx); err != nil {
		log.Error("relay", "err", err)
		os.Exit(1)
	}
}
