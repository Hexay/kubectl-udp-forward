package main

import (
	"context"
	"os"
	"os/signal"
	"runtime/pprof"
	"syscall"

	"github.com/Hexay/kubectl-udp-forward/internal/cli"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	stopProfile := startProfile(os.Getenv("UDPF_CPUPROFILE"))
	err := cli.NewRootCmd().ExecuteContext(ctx)
	stopProfile()
	if err != nil {
		os.Exit(1)
	}
}

// startProfile writes a CPU profile to path until the returned func runs;
// used by e2e/bench-cluster.sh. Empty path does nothing.
func startProfile(path string) func() {
	if path == "" {
		return func() {}
	}
	f, err := os.Create(path)
	if err != nil {
		return func() {}
	}
	if err := pprof.StartCPUProfile(f); err != nil {
		f.Close()
		return func() {}
	}
	return func() {
		pprof.StopCPUProfile()
		f.Close()
	}
}
