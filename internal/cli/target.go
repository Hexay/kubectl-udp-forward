package cli

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	cmdutil "k8s.io/kubectl/pkg/cmd/util"
	"k8s.io/kubectl/pkg/polymorphichelpers"

	"github.com/Hexay/kubectl-udp-forward/internal/kube"
)

// target is one TYPE/NAME with its port arguments; an empty namespace means
// the command's.
type target struct {
	namespace string
	args      []string
}

// readTargets parses a targets file: one "[-n NAMESPACE] TYPE/NAME PORT..."
// per line, with blank lines and lines starting with # ignored.
func readTargets(path string) ([]target, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	var out []target
	sc := bufio.NewScanner(file)
	for n := 1; sc.Scan(); n++ {
		fields := strings.Fields(sc.Text())
		if len(fields) == 0 || strings.HasPrefix(fields[0], "#") {
			continue
		}
		var t target
		switch {
		case fields[0] == "-n" || fields[0] == "--namespace":
			if len(fields) < 2 {
				return nil, fmt.Errorf("%s:%d: %s needs a namespace", path, n, fields[0])
			}
			t.namespace, fields = fields[1], fields[2:]
		case strings.HasPrefix(fields[0], "--namespace="):
			t.namespace, fields = strings.TrimPrefix(fields[0], "--namespace="), fields[1:]
		}
		if len(fields) < 2 || strings.HasPrefix(fields[0], "-") {
			return nil, fmt.Errorf("%s:%d: want [-n NAMESPACE] TYPE/NAME PORT...", path, n)
		}
		t.args = fields
		out = append(out, t)
	}
	if err := sc.Err(); err != nil {
		return nil, err
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("%s lists no targets", path)
	}
	return out, nil
}

// forwardSet is one target's follower and local sockets.
type forwardSet struct {
	fol   *follower
	socks []bound
}

func (s *forwardSet) Close() {
	for _, b := range s.socks {
		b.Close()
	}
	s.fol.Close()
}

// cluster is what every target of one run shares.
type cluster struct {
	o         *options
	factory   cmdutil.Factory
	cs        kubernetes.Interface
	config    *rest.Config
	defaultNS string
	patch     []byte
	log       *slog.Logger
	// relays holds the --relay-pod relay of each namespace in use
	relays map[string]*relayPod
}

func (c *cluster) Close() {
	for _, r := range c.relays {
		r.Close()
	}
}

func (c *cluster) relayFor(ns string) (*relayPod, error) {
	if r, ok := c.relays[ns]; ok {
		return r, nil
	}
	tmpl, err := kube.RelayPod(c.o.image, c.o.relayIdle, c.patch)
	if err != nil {
		return nil, err
	}
	relayNS := ns
	if tmpl.Namespace != "" {
		relayNS = tmpl.Namespace
	}
	r := &relayPod{
		relays: c.cs.CoreV1().Pods(relayNS), targets: c.cs.CoreV1().Pods(ns),
		config: c.config, client: c.cs.CoreV1().RESTClient(), ns: relayNS,
		template: tmpl, timeout: c.o.podTimeout, log: c.log, ips: map[string]string{},
	}
	c.relays[ns] = r
	return r, nil
}

// prepare resolves one target, connects its first relay and binds its local
// ports.
func (c *cluster) prepare(ctx context.Context, t target) (*forwardSet, error) {
	o := c.o
	ns := t.namespace
	if ns == "" {
		ns = c.defaultNS
	}
	portArgs := make([]portArg, 0, len(t.args)-1)
	for _, a := range t.args[1:] {
		p, err := parsePort(a)
		if err != nil {
			return nil, err
		}
		portArgs = append(portArgs, p)
	}
	obj, err := c.factory.NewBuilder().
		WithScheme(scheme.Scheme, scheme.Scheme.PrioritizedVersionsAllGroups()...).
		ContinueOnError().NamespaceParam(ns).DefaultNamespace().
		ResourceNames("pods", t.args[0]).Do().Object()
	if err != nil {
		return nil, err
	}
	pod, err := polymorphichelpers.AttachablePodForObjectFn(c.factory, obj, o.podTimeout)
	if err != nil {
		return nil, err
	}
	if !o.relayPod && pod.Spec.OS != nil && pod.Spec.OS.Name == corev1.Windows {
		return nil, errors.New("windows pods cannot take the relay; use --relay-pod")
	}
	svc, _ := obj.(*corev1.Service)
	ports, err := resolveNames(portArgs, svc, pod)
	if err != nil {
		return nil, err
	}
	if svc != nil {
		if ports, err = translateServicePorts(ports, svc, pod, func(msg string) { c.log.Warn(msg) }); err != nil {
			return nil, err
		}
	}

	pods := c.cs.CoreV1().Pods(ns)
	fol := &follower{
		pods:    pods,
		timeout: o.podTimeout,
		log:     c.log,
		notify:  func(p string) { fmt.Printf("Now forwarding to pod %s\n", p) },
	}
	if o.relayPod {
		relay, err := c.relayFor(ns)
		if err != nil {
			return nil, err
		}
		fol.connect, fol.hostOf = relay.connect, relay.hostOf
	} else {
		injector := &kube.Injector{Pods: pods, Image: o.image, IdleExit: o.relayIdle, Timeout: o.podTimeout, Log: c.log}
		fol.connect = func(ctx context.Context, pod string) (streamOpener, error) {
			s := &kube.PodStreams{Config: c.config, URL: kube.PortForwardURL(c.cs.CoreV1().RESTClient(), ns, pod)}
			port, err := injector.Ensure(ctx, pod, s.Ping)
			if err != nil {
				s.Close()
				return nil, err
			}
			s.Port = port
			return s, nil
		}
	}
	if _, isPod := obj.(*corev1.Pod); !isPod && o.follow {
		_, sel, err := polymorphichelpers.SelectorsForObject(obj)
		if err != nil {
			return nil, err
		}
		fol.selector = sel.String()
		fol.rollouts = svc == nil
	}
	if err := fol.start(ctx, pod.Name); err != nil {
		return nil, err
	}
	loopback := "127.0.0.1"
	if o.ipv6 {
		loopback = "::1"
	}
	socks, err := listen(os.Stdout, o.addresses, ports, loopback)
	if err != nil {
		fol.Close()
		return nil, err
	}
	return &forwardSet{fol: fol, socks: socks}, nil
}
