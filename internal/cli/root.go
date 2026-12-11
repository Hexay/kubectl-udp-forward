// Package cli wires the kubectl plugin command line.
package cli

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"sync"
	"time"

	"github.com/spf13/cobra"
	"k8s.io/cli-runtime/pkg/genericclioptions"
	cmdutil "k8s.io/kubectl/pkg/cmd/util"
)

// version is set by release builds: -ldflags "-X github.com/Hexay/kubectl-udp-forward/internal/cli.version=v1.2.3".
var version = "dev"

const imageRepo = "ghcr.io/hexay/kubectl-udp-forward"

// defaultImage pins the relay to the plugin's own release; dev builds have none.
func defaultImage() string {
	if version == "dev" {
		return ""
	}
	return imageRepo + ":" + version
}

type options struct {
	config     *genericclioptions.ConfigFlags
	addresses  []string
	image      string
	idle       time.Duration
	relayIdle  time.Duration
	podTimeout time.Duration
	ipv6       bool
	follow     bool
	verbose    bool
	file       string
	relayPod   bool
	patch      string
	patchFile  string
}

func NewRootCmd() *cobra.Command {
	o := &options{config: genericclioptions.NewConfigFlags(true)}
	cmd := &cobra.Command{
		Use:         "udp-forward (TYPE/NAME [LOCAL_PORT:][HOST:]REMOTE_PORT[/tcp] [...] | -f FILE)",
		Annotations: map[string]string{cobra.CommandDisplayNameAnnotation: "kubectl udp-forward"},
		Short:       "Forward local UDP ports to a pod",
		Long: `Forward local UDP ports to a pod, like kubectl port-forward does for TCP.

A small relay is injected into the pod as an ephemeral container, so it shares
the pod's network namespace and reaches UDP listeners bound to 127.0.0.1.
For workload and service targets it follows the pods: a hot standby relay in a
second pod takes over as soon as the current pod starts terminating.

A port ending in /tcp is forwarded as TCP through the same relay, for services
that use both protocols on one port. With HOST, the relay sends to that name or
address instead of the pod's loopback, using the pod's DNS and network
identity. REMOTE_PORT may be a port name.

With --relay-pod nothing is added to the target: a separate relay pod is
created, reaches the target by pod IP and is deleted on exit. That works with
any container runtime and with Windows pods, but not for listeners bound to
127.0.0.1, and it needs create and delete on pods.

With -f, each line of FILE is "[-n NAMESPACE] TYPE/NAME PORT...", and all of
them are forwarded at once.

Needs RBAC for get/list/watch on pods, update on pods/ephemeralcontainers and
create on pods/portforward. Ephemeral containers cannot be removed: the relay
exits once unused and stays listed as terminated until the pod is replaced.`,
		Example: `  kubectl udp-forward pod/coredns-abc 5353:53
  kubectl udp-forward -n game deploy/server :7777
  kubectl udp-forward svc/statsd 8125
  kubectl udp-forward svc/dns 5353:53 5353:53/tcp
  kubectl udp-forward -n kube-system svc/kube-dns 5353:dns
  kubectl udp-forward deploy/app 5353:kube-dns.kube-system:53
  kubectl udp-forward --relay-pod deploy/sandboxed 7777
  kubectl udp-forward -f targets.txt`,
		Version:      version,
		SilenceUsage: true,
		RunE:         func(cmd *cobra.Command, args []string) error { return o.run(cmd.Context(), args) },
	}
	fl := cmd.Flags()
	o.config.AddFlags(fl)
	fl.StringSliceVar(&o.addresses, "address", []string{"localhost"}, "local addresses to listen on (comma separated)")
	fl.StringVar(&o.image, "image", defaultImage(), "relay image to inject")
	fl.DurationVar(&o.idle, "idle-timeout", time.Minute, "close a UDP session after this long without traffic")
	fl.DurationVar(&o.relayIdle, "relay-idle-exit", 10*time.Minute, "relay exits after this long with no forwarder connected")
	fl.DurationVar(&o.podTimeout, "pod-running-timeout", time.Minute, "how long to wait for the pod and relay to be running")
	fl.BoolVar(&o.ipv6, "ipv6", false, "reach the pod's [::1] instead of 127.0.0.1 (ports without HOST)")
	fl.BoolVar(&o.follow, "follow", true, "for workload and service targets, move to a replacement pod when the current one goes away")
	fl.BoolVarP(&o.verbose, "verbose", "V", false, "log every session")
	fl.StringVarP(&o.file, "file", "f", "", "forward every target listed in this file, one \"[-n NAMESPACE] TYPE/NAME PORT...\" per line")
	fl.BoolVar(&o.relayPod, "relay-pod", false, "run the relay in a separate pod instead of injecting it into the target")
	fl.StringVar(&o.patch, "relay-pod-patch", "", "strategic merge patch (JSON or YAML) applied to the relay pod")
	fl.StringVar(&o.patchFile, "relay-pod-patch-file", "", "file holding a strategic merge patch for the relay pod")
	return cmd
}

func (o *options) targets(args []string) ([]target, error) {
	switch {
	case o.file != "" && len(args) > 0:
		return nil, errors.New("give targets either as arguments or with -f, not both")
	case o.file != "":
		return readTargets(o.file)
	case len(args) < 2:
		return nil, errors.New("want TYPE/NAME and at least one port, or -f FILE")
	}
	return []target{{args: args}}, nil
}

func (o *options) relayPatch() ([]byte, error) {
	switch {
	case o.patch != "" && o.patchFile != "":
		return nil, errors.New("give --relay-pod-patch or --relay-pod-patch-file, not both")
	case (o.patch != "" || o.patchFile != "") && !o.relayPod:
		return nil, errors.New("a relay pod patch needs --relay-pod")
	case o.patchFile != "":
		return os.ReadFile(o.patchFile)
	}
	return []byte(o.patch), nil
}

func (o *options) run(ctx context.Context, args []string) error {
	level := slog.LevelWarn
	if o.verbose {
		level = slog.LevelDebug
	}
	log := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: level}))
	if o.image == "" {
		return errors.New("no relay image: pass --image (dev builds have no default)")
	}
	targets, err := o.targets(args)
	if err != nil {
		return err
	}
	patch, err := o.relayPatch()
	if err != nil {
		return err
	}
	c := &cluster{o: o, factory: cmdutil.NewFactory(o.config), patch: patch, log: log, relays: map[string]*relayPod{}}
	if c.defaultNS, _, err = o.config.ToRawKubeConfigLoader().Namespace(); err != nil {
		return err
	}
	if c.config, err = c.factory.ToRESTConfig(); err != nil {
		return err
	}
	if c.cs, err = c.factory.KubernetesClientSet(); err != nil {
		return err
	}
	defer c.Close()
	sets := make([]*forwardSet, 0, len(targets))
	defer func() {
		for _, s := range sets {
			s.Close()
		}
	}()
	for _, t := range targets {
		s, err := c.prepare(ctx, t)
		if err != nil {
			return err
		}
		sets = append(sets, s)
	}
	return o.serve(ctx, sets, log)
}

// serve runs every follower and forwarder until ctx is done or one fails.
func (o *options) serve(ctx context.Context, sets []*forwardSet, log *slog.Logger) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	var (
		wg       sync.WaitGroup
		firstErr error
		once     sync.Once
	)
	run := func(f func(context.Context) error) {
		wg.Go(func() {
			if err := f(ctx); err != nil {
				once.Do(func() { firstErr = err })
				cancel()
			}
		})
	}
	for _, s := range sets {
		run(s.fol.Run)
		for _, b := range s.socks {
			run(b.server(s.fol, o.idle, log))
		}
	}
	wg.Wait()
	return firstErr
}
