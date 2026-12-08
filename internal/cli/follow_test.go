package cli

import (
	"context"
	"io"
	"log/slog"
	"net"
	"sync/atomic"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"
)

type stubOpener struct {
	pod    string
	closed atomic.Bool
}

func (s *stubOpener) Open(context.Context) (io.ReadWriteCloser, error) {
	c, _ := net.Pipe()
	return c, nil
}
func (s *stubOpener) Close() { s.closed.Store(true) }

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

func newFollower(t *testing.T, selector string, pods ...*corev1.Pod) (*follower, *fake.Clientset, map[string]*stubOpener) {
	t.Helper()
	cs := fake.NewClientset()
	for _, p := range pods {
		if _, err := cs.CoreV1().Pods("ns").Create(context.Background(), p, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	openers := map[string]*stubOpener{}
	f := &follower{
		pods:     cs.CoreV1().Pods("ns"),
		selector: selector,
		interval: 10 * time.Millisecond,
		timeout:  2 * time.Second,
		log:      slog.New(slog.NewTextHandler(io.Discard, nil)),
		notify:   func(string) {},
		connect: func(_ context.Context, pod string) (streamOpener, error) {
			s := &stubOpener{pod: pod}
			openers[pod] = s
			return s, nil
		},
	}
	if err := f.start(context.Background(), pods[0].Name); err != nil {
		t.Fatal(err)
	}
	return f, cs, openers
}

func TestPinnedPodStopsWhenGone(t *testing.T) {
	f, cs, _ := newFollower(t, "", readyPod("p1", true))
	done := make(chan error, 1)
	go func() { done <- f.Run(context.Background()) }()
	cs.CoreV1().Pods("ns").Delete(context.Background(), "p1", metav1.DeleteOptions{})
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("expected an error when the pinned pod is gone")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Run did not stop")
	}
}

func TestFollowsReplacementPod(t *testing.T) {
	f, cs, openers := newFollower(t, "app=echo", readyPod("p1", true))
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go f.Run(ctx)

	cs.CoreV1().Pods("ns").Create(ctx, readyPod("p2-notready", false), metav1.CreateOptions{})
	cs.CoreV1().Pods("ns").Create(ctx, readyPod("p2", true), metav1.CreateOptions{})
	cs.CoreV1().Pods("ns").Delete(ctx, "p1", metav1.DeleteOptions{})

	deadline := time.Now().Add(2 * time.Second)
	for {
		f.mu.Lock()
		pod := f.pod
		f.mu.Unlock()
		if pod == "p2" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("still on %q", pod)
		}
		time.Sleep(10 * time.Millisecond)
	}
	if !openers["p1"].closed.Load() {
		t.Fatal("old pod's streams were not closed")
	}
	if _, err := f.Open(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestPickPodSkipsTerminatingAndNotReady(t *testing.T) {
	terminating := readyPod("old", true)
	now := metav1.Now()
	terminating.DeletionTimestamp = &now
	pods := []corev1.Pod{*terminating, *readyPod("cold", false), *readyPod("excluded", true), *readyPod("good", true)}
	if got := pickPod(pods, "excluded"); got == nil || got.Name != "good" {
		t.Fatalf("got %v", got)
	}
	if got := pickPod(pods[:2], ""); got != nil {
		t.Fatalf("got %s, want none", got.Name)
	}
}
