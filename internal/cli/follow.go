package cli

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"sort"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/wait"
	corev1client "k8s.io/client-go/kubernetes/typed/core/v1"
	"k8s.io/kubectl/pkg/util/podutils"
)

// streamOpener is one pod's relay connection; kube.PodStreams satisfies it.
type streamOpener interface {
	Open(ctx context.Context) (io.ReadWriteCloser, error)
	Close()
}

var errSwitching = errors.New("switching to another pod")

// follower keeps forwarders pointed at a live pod. With a selector (workload
// or service target) it moves to another ready pod when the current one goes
// away, e.g. in a rolling update; with none it stops, like kubectl
// port-forward. UDP has no connections, so clients only see dropped datagrams
// during the switch.
type follower struct {
	pods     corev1client.PodInterface
	selector string
	connect  func(ctx context.Context, pod string) (streamOpener, error)
	interval time.Duration
	timeout  time.Duration
	log      *slog.Logger
	notify   func(pod string)

	mu  sync.Mutex
	pod string
	cur streamOpener
}

func (f *follower) start(ctx context.Context, pod string) error {
	s, err := f.connect(ctx, pod)
	if err != nil {
		return err
	}
	f.swap(pod, s)
	return nil
}

func (f *follower) Open(ctx context.Context) (io.ReadWriteCloser, error) {
	f.mu.Lock()
	cur := f.cur
	f.mu.Unlock()
	if cur == nil {
		return nil, errSwitching
	}
	return cur.Open(ctx)
}

func (f *follower) Close() { f.swap("", nil) }

// Run polls the current pod until ctx is done or following fails.
func (f *follower) Run(ctx context.Context) error {
	t := time.NewTicker(f.interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-t.C:
		}
		f.mu.Lock()
		name := f.pod
		f.mu.Unlock()
		pod, err := f.pods.Get(ctx, name, metav1.GetOptions{})
		switch {
		case err == nil && alive(pod):
			continue
		case err != nil && !apierrors.IsNotFound(err):
			f.log.Debug("checking pod", "pod", name, "err", err)
			continue
		case f.selector == "":
			return fmt.Errorf("pod %s is gone; target a workload or service to follow its replacement", name)
		}
		if err := f.moveFrom(ctx, name); err != nil {
			return err
		}
	}
}

// moveFrom connects to a replacement before dropping the old pod, which may
// still be serving through its termination grace period.
func (f *follower) moveFrom(ctx context.Context, old string) error {
	f.log.Info("pod going away, looking for a replacement", "pod", old)
	err := wait.PollUntilContextTimeout(ctx, f.interval, f.timeout, true, func(ctx context.Context) (bool, error) {
		list, err := f.pods.List(ctx, metav1.ListOptions{LabelSelector: f.selector})
		if err != nil {
			return false, nil
		}
		next := pickPod(list.Items, old)
		if next == nil {
			return false, nil
		}
		s, err := f.connect(ctx, next.Name)
		if err != nil {
			f.log.Warn("connecting to replacement", "pod", next.Name, "err", err)
			return false, nil
		}
		f.swap(next.Name, s)
		f.notify(next.Name)
		return true, nil
	})
	if wait.Interrupted(err) {
		return fmt.Errorf("no ready replacement for pod %s within %s", old, f.timeout)
	}
	return err
}

func (f *follower) swap(pod string, s streamOpener) {
	f.mu.Lock()
	prev := f.cur
	f.pod, f.cur = pod, s
	f.mu.Unlock()
	if prev != nil {
		prev.Close()
	}
}

func alive(p *corev1.Pod) bool {
	return p.DeletionTimestamp == nil && p.Status.Phase == corev1.PodRunning
}

// pickPod chooses like kubectl does for workloads (most active first), among
// ready pods that are not terminating and not the one being replaced.
func pickPod(pods []corev1.Pod, exclude string) *corev1.Pod {
	var ready []*corev1.Pod
	for i := range pods {
		p := &pods[i]
		if p.Name != exclude && alive(p) && podutils.IsPodReady(p) {
			ready = append(ready, p)
		}
	}
	if len(ready) == 0 {
		return nil
	}
	sort.Sort(sort.Reverse(podutils.ActivePods(ready)))
	return ready[0]
}
