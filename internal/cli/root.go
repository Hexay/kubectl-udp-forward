// Package cli wires the kubectl plugin command line.
package cli

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"sync"
	"time"

	"github.com/spf13/cobra"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/cli-runtime/pkg/genericclioptions"
	"k8s.io/client-go/kubernetes/scheme"
	cmdutil "k8s.io/kubectl/pkg/cmd/util"
	"k8s.io/kubectl/pkg/polymorphichelpers"

	"github.com/Hexay/kubectl-udp-forward/internal/kube"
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
}

func NewRootCmd() *cobra.Command {
	o := &options{config: genericclioptions.NewConfigFlags(true)}
	cmd := &cobra.Command{
		Use:         "udp-forward TYPE/NAME [LOCAL_PORT:][HOST:]REMOTE_PORT[/tcp] [...]",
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
identity.

Needs RBAC for get/list/watch on pods, update on pods/ephemeralcontainers and
create on pods/portforward. Ephemeral containers cannot be removed: the relay
exits once unused and stays listed as terminated until the pod is replaced.`,
		Example: `  kubectl udp-forward pod/coredns-abc 5353:53
  kubectl udp-forward -n game deploy/server :7777
  kubectl udp-forward svc/statsd 8125
  kubectl udp-forward svc/dns 5353:53 5353:53/tcp
  kubectl udp-forward deploy/app 5353:kube-dns.kube-system:53`,
		Args:         cobra.MinimumNArgs(2),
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
	return cmd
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
	ports := make([]portSpec, 0, len(args)-1)
	for _, a := range args[1:] {
		p, err := parsePort(a)
		if err != nil {
			return err
		}
		ports = append(ports, p)
	}

	f := cmdutil.NewFactory(o.config)
	ns, _, err := o.config.ToRawKubeConfigLoader().Namespace()
	if err != nil {
		return err
	}
	obj, err := f.NewBuilder().
		WithScheme(scheme.Scheme, scheme.Scheme.PrioritizedVersionsAllGroups()...).
		ContinueOnError().NamespaceParam(ns).DefaultNamespace().
		ResourceNames("pods", args[0]).Do().Object()
	if err != nil {
		return err
	}
	pod, err := polymorphichelpers.AttachablePodForObjectFn(f, obj, o.podTimeout)
	if err != nil {
		return err
	}
	if pod.Spec.OS != nil && pod.Spec.OS.Name == corev1.Windows {
		return errors.New("windows pods are not supported")
	}
	if svc, ok := obj.(*corev1.Service); ok {
		if ports, err = translateServicePorts(ports, svc, pod, func(msg string) { log.Warn(msg) }); err != nil {
			return err
		}
	}

	restConfig, err := f.ToRESTConfig()
	if err != nil {
		return err
	}
	cs, err := f.KubernetesClientSet()
	if err != nil {
		return err
	}
	pods := cs.CoreV1().Pods(ns)
	injector := &kube.Injector{Pods: pods, Image: o.image, IdleExit: o.relayIdle, Timeout: o.podTimeout, Log: log}
	fol := &follower{
		pods:    pods,
		timeout: o.podTimeout,
		log:     log,
		notify:  func(p string) { fmt.Printf("Now forwarding to pod %s\n", p) },
		connect: func(ctx context.Context, pod string) (streamOpener, error) {
			s := &kube.PodStreams{Config: restConfig, URL: kube.PortForwardURL(cs.CoreV1().RESTClient(), ns, pod)}
			port, err := injector.Ensure(ctx, pod, s.Ping)
			if err != nil {
				s.Close()
				return nil, err
			}
			s.Port = port
			return s, nil
		},
	}
	if _, isPod := obj.(*corev1.Pod); !isPod && o.follow {
		_, sel, err := polymorphichelpers.SelectorsForObject(obj)
		if err != nil {
			return err
		}
		fol.selector = sel.String()
		_, isService := obj.(*corev1.Service)
		fol.rollouts = !isService
	}
	if err := fol.start(ctx, pod.Name); err != nil {
		return err
	}
	defer fol.Close()

	loopback := "127.0.0.1"
	if o.ipv6 {
		loopback = "::1"
	}
	socks, err := listen(os.Stdout, o.addresses, ports, loopback)
	if err != nil {
		return err
	}
	return o.serve(ctx, socks, fol, log)
}

func (o *options) serve(ctx context.Context, socks []bound, fol *follower, log *slog.Logger) error {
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
	run(fol.Run)
	for _, b := range socks {
		run(b.server(fol.Open, o.idle, log))
	}
	wg.Wait()
	return firstErr
}
