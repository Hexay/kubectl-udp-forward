// Package cli wires the kubectl plugin command line.
package cli

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"os"
	"strconv"
	"sync"
	"time"

	"github.com/spf13/cobra"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/cli-runtime/pkg/genericclioptions"
	"k8s.io/client-go/kubernetes/scheme"
	cmdutil "k8s.io/kubectl/pkg/cmd/util"
	"k8s.io/kubectl/pkg/polymorphichelpers"

	"github.com/Hexay/kubectl-udp-forward/internal/forward"
	"github.com/Hexay/kubectl-udp-forward/internal/frame"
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
		Use:         "udp-forward TYPE/NAME [LOCAL_PORT:]REMOTE_PORT [...]",
		Annotations: map[string]string{cobra.CommandDisplayNameAnnotation: "kubectl udp-forward"},
		Short:       "Forward local UDP ports to a pod",
		Long: `Forward local UDP ports to a pod, like kubectl port-forward does for TCP.

A small relay is injected into the pod as an ephemeral container, so it shares
the pod's network namespace and reaches UDP listeners bound to 127.0.0.1.
For workload and service targets it follows the pods: a hot standby relay in a
second pod takes over as soon as the current pod starts terminating.

Needs RBAC for get/list/watch on pods, update on pods/ephemeralcontainers and
create on pods/portforward. Ephemeral containers cannot be removed: the relay
exits once unused and stays listed as terminated until the pod is replaced.`,
		Example: `  kubectl udp-forward pod/coredns-abc 5353:53
  kubectl udp-forward -n game deploy/server :7777
  kubectl udp-forward svc/statsd 8125`,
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
	fl.BoolVar(&o.ipv6, "ipv6", false, "reach the pod's [::1] instead of 127.0.0.1")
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
	ports := make([]portPair, 0, len(args)-1)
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
		if ports, err = translateServicePorts(ports, svc, pod); err != nil {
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
			port, err := injector.Ensure(ctx, pod)
			if err != nil {
				return nil, err
			}
			return &kube.PodStreams{Config: restConfig, URL: kube.PortForwardURL(cs.CoreV1().RESTClient(), ns, pod), Port: port}, nil
		},
	}
	if _, isPod := obj.(*corev1.Pod); !isPod && o.follow {
		_, sel, err := polymorphichelpers.SelectorsForObject(obj)
		if err != nil {
			return err
		}
		fol.selector = sel.String()
	}
	if err := fol.start(ctx, pod.Name); err != nil {
		return err
	}
	defer fol.Close()

	conns, err := o.listen(ports)
	if err != nil {
		return err
	}
	return o.serve(ctx, conns, fol, log)
}

type boundPort struct {
	conn   *net.UDPConn
	remote uint16
}

func (o *options) listen(ports []portPair) ([]boundPort, error) {
	required, optional := listenAddresses(o.addresses)
	var bound []boundPort
	fail := func(err error) ([]boundPort, error) {
		for _, b := range bound {
			b.conn.Close()
		}
		return nil, err
	}
	for _, p := range ports {
		local := p.Local
		for i, addr := range append(required, optional...) {
			conn, err := net.ListenPacket("udp", net.JoinHostPort(addr, strconv.Itoa(int(local))))
			if err != nil {
				if i >= len(required) {
					continue
				}
				return fail(fmt.Errorf("listening on %s: %w", addr, err))
			}
			if local == 0 {
				local = uint16(conn.LocalAddr().(*net.UDPAddr).Port)
			}
			fmt.Printf("Forwarding from %s -> %d/udp\n", conn.LocalAddr(), p.Remote)
			bound = append(bound, boundPort{conn.(*net.UDPConn), p.Remote})
		}
	}
	return bound, nil
}

func (o *options) serve(ctx context.Context, bound []boundPort, fol *follower, log *slog.Logger) error {
	family := frame.FamilyIPv4
	if o.ipv6 {
		family = frame.FamilyIPv6
	}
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
	for _, b := range bound {
		fw := &forward.Forwarder{Conn: b.conn, Open: fol.Open, Target: frame.Header{Family: family, Port: b.remote}, Idle: o.idle, Log: log}
		run(fw.Serve)
	}
	wg.Wait()
	return firstErr
}
