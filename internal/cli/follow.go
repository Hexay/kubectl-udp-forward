package cli

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	corev1 "k8s.io/api/core/v1"
	corev1client "k8s.io/client-go/kubernetes/typed/core/v1"
	"k8s.io/client-go/tools/cache"

	"github.com/Hexay/kubectl-udp-forward/internal/kube"
)

// streamOpener is one pod's relay connection; kube.PodStreams satisfies it.
type streamOpener interface {
	Open(ctx context.Context) (io.ReadWriteCloser, error)
	Close()
}

var errSwitching = errors.New("switching to another pod")

// retryAfter spaces out injection attempts into a pod that just failed one.
const retryAfter = 5 * time.Second

// relayConn is a connected relay plus a held keepalive flow. The flow keeps
// the relay from idling out and ends the moment the relay or the tunnel dies.
type relayConn struct {
	pod    string
	opener streamOpener
	pin    io.Closer
	dead   atomic.Bool
}

func (r *relayConn) close() {
	r.pin.Close()
	r.opener.Close()
}

// follower keeps forwarders pointed at a live pod, driven by pod watch events
// and relay keepalives rather than polling. With a selector (workload or
// service target) it keeps a hot standby relay in a second pod and switches
// to it as soon as the current pod starts terminating or turns unready; with
// none it stops when the pod goes, like kubectl port-forward. UDP has no
// connections, so clients only see dropped datagrams during a switch.
type follower struct {
	pods     corev1client.PodInterface
	selector string
	// rollouts moves to a ready pod of a newer revision before the current
	// pod goes. Right for one workload; a service may front several, whose
	// revisions are unrelated.
	rollouts bool
	connect  func(ctx context.Context, pod string) (streamOpener, error)
	// hostOf, when set, is where a pod's own ports are reached from its
	// relay; nil means the relay shares the pod's loopback.
	hostOf func(pod string) string
	timeout  time.Duration
	log      *slog.Logger
	notify   func(pod string)

	mu  sync.Mutex
	cur *relayConn

	kicks  chan struct{}
	warmed chan warmResult

	// owned by Run's loop
	standby *relayConn
	warming string
	failed  map[string]time.Time
}

type warmResult struct {
	pod string
	rc  *relayConn
	err error
}

func (f *follower) start(ctx context.Context, pod string) error {
	f.kicks = make(chan struct{}, 1)
	f.warmed = make(chan warmResult, 1)
	f.failed = map[string]time.Time{}
	rc, err := f.dial(ctx, pod)
	if err != nil {
		return err
	}
	f.swap(rc)
	return nil
}

func (f *follower) Open(ctx context.Context) (io.ReadWriteCloser, error) {
	cur := f.current()
	if cur == nil {
		return nil, errSwitching
	}
	return cur.opener.Open(ctx)
}

// podHost is hostOf for the pod now in use.
func (f *follower) podHost() string {
	if cur := f.current(); cur != nil {
		return f.hostOf(cur.pod)
	}
	return ""
}

func (f *follower) Close() { f.swap(nil) }

func (f *follower) current() *relayConn {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.cur
}

func (f *follower) swap(rc *relayConn) {
	f.mu.Lock()
	prev := f.cur
	f.cur = rc
	f.mu.Unlock()
	if prev != nil {
		prev.close()
	}
}

func (f *follower) kick() {
	select {
	case f.kicks <- struct{}{}:
	default:
	}
}

// dial injects or reuses the pod's relay and holds a keepalive flow to it.
func (f *follower) dial(ctx context.Context, pod string) (*relayConn, error) {
	s, err := f.connect(ctx, pod)
	if err != nil {
		return nil, err
	}
	pin, err := s.Open(ctx)
	if err != nil {
		s.Close()
		return nil, fmt.Errorf("opening keepalive flow: %w", err)
	}
	rc := &relayConn{pod: pod, opener: s, pin: pin}
	go func() {
		io.Copy(io.Discard, pin)
		rc.dead.Store(true)
		f.kick()
	}()
	return rc, nil
}

func (f *follower) warm(ctx context.Context, pod string) {
	f.warming = pod
	go func() {
		rc, err := f.dial(ctx, pod)
		select {
		case f.warmed <- warmResult{pod, rc, err}:
		case <-ctx.Done():
			if rc != nil {
				rc.close()
			}
		}
	}()
}

// Run follows the pod until ctx is done or following fails.
func (f *follower) Run(ctx context.Context) error {
	defer func() {
		if f.standby != nil {
			f.standby.close()
		}
	}()
	kick := func(any) { f.kick() }
	store, ctl := cache.NewInformerWithOptions(cache.InformerOptions{
		ListerWatcher: kube.PodListWatch(f.pods, f.current().pod, f.selector),
		ObjectType:    &corev1.Pod{},
		Handler: cache.ResourceEventHandlerFuncs{
			AddFunc: kick, DeleteFunc: kick, UpdateFunc: func(_, _ any) { f.kick() },
		},
	})
	go ctl.RunWithContext(ctx)
	if !cache.WaitForCacheSync(ctx.Done(), ctl.HasSynced) {
		return nil
	}
	var deadline, retry <-chan time.Time
	for {
		lost, err := f.reconcile(ctx, podsIn(store))
		if err != nil {
			return err
		}
		switch {
		case !lost:
			deadline = nil
		case deadline == nil:
			f.log.Info("pod going away, switching", "pod", f.current().pod)
			deadline = time.After(f.timeout)
		}
		select {
		case <-ctx.Done():
			return nil
		case <-f.kicks:
		case <-retry:
		case r := <-f.warmed:
			f.warming = ""
			if r.err != nil {
				f.log.Warn("preparing relay", "pod", r.pod, "err", r.err)
				f.failed[r.pod] = time.Now()
				retry = time.After(retryAfter)
				continue
			}
			if f.standby != nil {
				f.standby.close()
			}
			f.standby = r.rc
			f.log.Info("standby relay ready", "pod", r.pod)
		case <-deadline:
			return fmt.Errorf("no ready replacement for pod %s within %s", f.current().pod, f.timeout)
		}
	}
}

// reconcile promotes the standby when the current relay is lost, its pod is
// unready, or (with rollouts) the standby's pod is ready on a newer revision,
// and keeps one standby warming or ready. It reports whether the
// current relay is lost with nothing to take over yet.
func (f *follower) reconcile(ctx context.Context, pods []*corev1.Pod) (bool, error) {
	byName := make(map[string]*corev1.Pod, len(pods))
	for _, p := range pods {
		byName[p.Name] = p
	}
	cur := f.current()
	p := byName[cur.pod]
	gone := !alive(p)
	lost := gone || cur.dead.Load()
	unready := f.selector != "" && !gone && !ready(p)
	if gone && f.selector == "" {
		return false, fmt.Errorf("pod %s is gone; target a workload or service to follow its replacement", cur.pod)
	}
	// a pinned pod serves whether or not it is ready, as with kubectl
	usable := func(p *corev1.Pod) bool { return ready(p) || (f.selector == "" && alive(p)) }

	if sb := f.standby; sb != nil && !sb.dead.Load() && usable(byName[sb.pod]) &&
		(lost || unready || (f.rollouts && supersedes(byName[sb.pod], p))) {
		f.standby = nil
		f.swap(sb)
		f.notify(sb.pod)
		return f.reconcile(ctx, pods)
	}

	skip := map[string]bool{cur.pod: true}
	for pod, t := range f.failed {
		if time.Since(t) < retryAfter {
			skip[pod] = true
		} else {
			delete(f.failed, pod)
		}
	}
	var want *corev1.Pod
	if f.selector != "" {
		keep := ""
		if f.standby != nil {
			keep = f.standby.pod
		}
		want = pickPod(pods, skip, keep, lost || unready)
	}
	// the relay died but its pod lives on: put a new relay in the same pod
	if cur.dead.Load() && !gone && !usable(want) && !f.recentlyFailed(cur.pod) {
		want = p
	}
	if sb := f.standby; sb != nil && (want == nil || sb.pod != want.Name || sb.dead.Load()) {
		f.standby = nil
		sb.close()
	}
	if f.standby == nil && want != nil && f.warming == "" {
		f.warm(ctx, want.Name)
	}
	return lost, nil
}

func (f *follower) recentlyFailed(pod string) bool {
	t, ok := f.failed[pod]
	return ok && time.Since(t) < retryAfter
}

func podsIn(store cache.Store) []*corev1.Pod {
	objs := store.List()
	pods := make([]*corev1.Pod, 0, len(objs))
	for _, o := range objs {
		if p, ok := o.(*corev1.Pod); ok {
			pods = append(pods, p)
		}
	}
	return pods
}
