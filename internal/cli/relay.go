package cli

import (
	"log/slog"
	"net"
	"os"
	"time"

	"github.com/spf13/cobra"

	"github.com/Hexay/kubectl-udp-forward/internal/relay"
)

func newRelayCmd() *cobra.Command {
	var (
		listen   string
		idleExit time.Duration
	)
	cmd := &cobra.Command{
		Use:    "relay",
		Short:  "Run the in-pod relay (started inside the target pod as an ephemeral container)",
		Hidden: true,
		Args:   cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			log := slog.New(slog.NewTextHandler(os.Stderr, nil))
			ln, err := net.Listen("tcp", listen)
			if err != nil {
				return err
			}
			log.Info("relay listening", "addr", ln.Addr().String(), "idle_exit", idleExit)
			r := &relay.Relay{Listener: ln, IdleExit: idleExit, Log: log}
			return r.Serve(cmd.Context())
		},
	}
	cmd.Flags().StringVar(&listen, "listen", "127.0.0.1:0", "TCP address to accept framed flows on")
	cmd.Flags().DurationVar(&idleExit, "idle-exit", 10*time.Minute, "exit after this long with no flows (0 = never)")
	return cmd
}
