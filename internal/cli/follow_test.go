package cli

import (
	"context"
	"io"
	"log/slog"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
)

// stubOpener stands in for a pod's relay; kill ends its keepalive flows as a
// dying relay would.
type stubOpener struct {
	mu     sync.Mutex
	peers  []net.Conn
	closed atomic.Bool
}

func (s *stubOpener) Open(context.Context) (io.ReadWriteCloser, error) {
	c, peer := net.Pipe()
	s.mu.Lock()
	s.peers = append(s.peers, peer)
	s.mu.Unlock()
	return c, nil
}

func (s *stubOpener) Close() { s.closed.Store(true); s.kill() }

func (s *stubOpener) kill() {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, p := range s.peers {
		p.Close()
	}
}

// relays records every connect, i.e. every relay injection, per pod.
type relays struct {
	mu   sync.Mutex
	byID map[string][]*stubOpener
}

func (r *relays) connect(_ context.Context, pod string) (streamOpener, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	s := &stubOpener{}
	r.byID[pod] = append(r.byID[pod], s)
	return s, nil
}

func (r *relays) count(pod string) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.byID[pod])
}

func (r *relays) first(pod string) *stubOpener {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.byID[pod][0]
}

func readyPod(name string, ready bool) *corev1.Pod {
	status := corev1.ConditionFalse
	if ready {
		status = corev1.ConditionTrue
	}
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "ns", Labels: map[string]string{"app": "echo"}},
		Status: corev1.PodStatus{Phase: corev1.PodRunning, Conditions: []corev1.PodCondition{
			{Type: corev1.PodReady, Status: status},
		}},
	}
}

// run starts f.Run and returns once its pod watch is open: the fake clientset
// drops events that land between an informer's list and its watch.
func run(t *testing.T, f *follower, cs *fake.Clientset) <-chan error {
	t.Helper()
	watching := make(chan struct{})
	var once sync.Once
	cs.PrependWatchReactor("pods", func(a k8stesting.Action) (bool, watch.Interface, error) {
		w, err := cs.Tracker().Watch(a.GetResource(), a.GetNamespace())
		once.Do(func() { close(watching) })
		return true, w, err
	})
	done := make(chan error, 1)
	go func() { done <- f.Run(t.Context()) }()
	select {
	case <-watching:
	case <-time.After(2 * time.Second):
		t.Fatal("Run never watched pods")
	}
	return done
}

func newFollower(t *testing.T, selector string, pods ...*corev1.Pod) (*follower, *fake.Clientset, *relays) {
	t.Helper()
	cs := fake.NewClientset()
	for _, p := range pods {
		if _, err := cs.CoreV1().Pods("ns").Create(context.Background(), p, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	r := &relays{byID: map[string][]*stubOpener{}}
	f := &follower{
		pods:     cs.CoreV1().Pods("ns"),
		selector: selector,
		timeout:  2 * time.Second,
		log:      slog.New(slog.NewTextHandler(io.Discard, nil)),
		notify:   func(string) {},
		connect:  r.connect,
	}
	if err := f.start(context.Background(), pods[0].Name); err != nil {
		t.Fatal(err)
	}
	return f, cs, r
}

func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for " + what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func (f *follower) currentPod() string {
	if c := f.current(); c != nil {
		return c.pod
	}
	return ""
}

func TestPinnedPodStopsWhenGone(t *testing.T) {
	f, cs, _ := newFollower(t, "", readyPod("p1", true))
	done := run(t, f, cs)
	cs.CoreV1().Pods("ns").Delete(t.Context(), "p1", metav1.DeleteOptions{})
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("expected an error when the pinned pod is gone")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Run did not stop")
	}
}

func TestStandbyTakesOverWithoutNewInjection(t *testing.T) {
	f, cs, r := newFollower(t, "app=echo", readyPod("p1", true), readyPod("p2", true))
	ctx := t.Context()
	run(t, f, cs)
	eventually(t, "standby in p2", func() bool { return r.count("p2") == 1 })

	cs.CoreV1().Pods("ns").Delete(ctx, "p1", metav1.DeleteOptions{})
	eventually(t, "switch to p2", func() bool { return f.currentPod() == "p2" })
	if n := r.count("p2"); n != 1 {
		t.Fatalf("%d injections into p2, want the standby reused", n)
	}
	if !r.first("p1").closed.Load() {
		t.Fatal("old pod's streams were not closed")
	}
	if _, err := f.Open(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestFollowsReplacementPod(t *testing.T) {
	f, cs, _ := newFollower(t, "app=echo", readyPod("p1", true))
	ctx := t.Context()
	run(t, f, cs)

	cs.CoreV1().Pods("ns").Create(ctx, readyPod("p2-notready", false), metav1.CreateOptions{})
	cs.CoreV1().Pods("ns").Create(ctx, readyPod("p2", true), metav1.CreateOptions{})
	cs.CoreV1().Pods("ns").Delete(ctx, "p1", metav1.DeleteOptions{})
	eventually(t, "switch to p2", func() bool { return f.currentPod() == "p2" })
}

// A rollout's new pod gets its relay while still starting, takes over the
// moment it is ready, and the old pod is never waited on.
func TestMovesToNewRevisionOnceReady(t *testing.T) {
	rev := func(p *corev1.Pod, hash string, created int64) *corev1.Pod {
		p.Labels["pod-template-hash"] = hash
		p.CreationTimestamp = metav1.NewTime(time.Unix(created, 0))
		return p
	}
	f, cs, r := newFollower(t, "app=echo", rev(readyPod("old", true), "v1", 1))
	f.rollouts = true
	ctx := t.Context()
	run(t, f, cs)

	starting := rev(readyPod("new", false), "v2", 2)
	starting.Status.Phase = corev1.PodPending
	starting.Spec.NodeName = "node"
	cs.CoreV1().Pods("ns").Create(ctx, starting, metav1.CreateOptions{})
	eventually(t, "standby in the starting pod", func() bool { return r.count("new") == 1 })
	if got := f.currentPod(); got != "old" {
		t.Fatalf("moved to %s before it was ready", got)
	}

	cs.CoreV1().Pods("ns").Update(ctx, rev(readyPod("new", true), "v2", 2), metav1.UpdateOptions{})
	eventually(t, "switch to the new revision", func() bool { return f.currentPod() == "new" })
	if n := r.count("new"); n != 1 {
		t.Fatalf("%d injections into the new pod, want the standby reused", n)
	}
}

// A service can front several workloads, so a newer revision alone is no
// reason to leave a healthy pod.
func TestServiceTargetStaysUntilItsPodGoes(t *testing.T) {
	rev := func(p *corev1.Pod, hash string, created int64) *corev1.Pod {
		p.Labels["pod-template-hash"] = hash
		p.CreationTimestamp = metav1.NewTime(time.Unix(created, 0))
		return p
	}
	f, cs, r := newFollower(t, "app=echo", rev(readyPod("stable", true), "v1", 1))
	ctx := t.Context()
	run(t, f, cs)

	cs.CoreV1().Pods("ns").Create(ctx, rev(readyPod("canary", true), "v2", 2), metav1.CreateOptions{})
	eventually(t, "standby in the canary", func() bool { return r.count("canary") == 1 })
	time.Sleep(50 * time.Millisecond)
	if got := f.currentPod(); got != "stable" {
		t.Fatalf("moved to %s while its pod was healthy", got)
	}
	cs.CoreV1().Pods("ns").Delete(ctx, "stable", metav1.DeleteOptions{})
	eventually(t, "switch once the pod is gone", func() bool { return f.currentPod() == "canary" })
}

func TestReplacesDeadRelayInSamePod(t *testing.T) {
	f, cs, r := newFollower(t, "", readyPod("p1", true))
	run(t, f, cs)

	old := f.current()
	r.first("p1").kill()
	eventually(t, "new relay in p1", func() bool { c := f.current(); return c != nil && c != old })
	if n := r.count("p1"); n != 2 {
		t.Fatalf("%d connects to p1, want 2", n)
	}
}

func TestPickPod(t *testing.T) {
	at := func(name, rev string, created int, isReady bool) *corev1.Pod {
		p := readyPod(name, isReady)
		p.Labels["pod-template-hash"] = rev
		p.CreationTimestamp = metav1.NewTime(time.Unix(int64(created), 0))
		return p
	}
	terminating := at("dying", "new", 9, true)
	terminating.DeletionTimestamp = &metav1.Time{Time: time.Unix(10, 0)}
	pods := []*corev1.Pod{
		at("old-a", "old", 1, true), at("old-b", "old", 2, true),
		at("new-a", "new", 5, false), at("new-b", "new", 6, true), terminating,
	}
	cases := []struct {
		name      string
		skip      map[string]bool
		keep      string
		needReady bool
		want      string
	}{
		{"newest revision, newest pod", nil, "", false, "new-b"},
		{"keeps an equally good standby", nil, "new-a", false, "new-a"},
		{"leaves an older revision", nil, "old-b", false, "new-b"},
		{"ready first when urgent", map[string]bool{"new-b": true}, "new-a", true, "old-b"},
		{"unready when nothing else", map[string]bool{"new-b": true, "old-a": true, "old-b": true}, "", true, "new-a"},
	}
	for _, c := range cases {
		got := pickPod(pods, c.skip, c.keep, c.needReady)
		if got == nil || got.Name != c.want {
			t.Errorf("%s: got %v, want %s", c.name, got, c.want)
		}
	}
	if got := pickPod(pods[4:], nil, "", false); got != nil {
		t.Errorf("terminating pod picked: %s", got.Name)
	}
}
