package kube

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync/atomic"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
)

const img = "example/relay:1"

func podWith(state corev1.ContainerState, image string) *corev1.Pod {
	c := RelayContainer(NamePrefix+"abc", image, 31337, time.Minute)
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "p", Namespace: "ns"},
		Spec:       corev1.PodSpec{EphemeralContainers: []corev1.EphemeralContainer{c}},
		Status: corev1.PodStatus{
			Phase:                      corev1.PodRunning,
			EphemeralContainerStatuses: []corev1.ContainerStatus{{Name: c.Name, State: state}},
		},
	}
}

func TestLiveRelay(t *testing.T) {
	running := corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}
	if port, _, isRunning, ok := LiveRelay(podWith(running, img), img); !ok || !isRunning || port != 31337 {
		t.Fatalf("got %d %v", port, ok)
	}
	if _, _, _, ok := LiveRelay(podWith(running, "other:2"), img); ok {
		t.Fatal("reused a relay with a different image")
	}
	done := corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 0}}
	if _, _, isRunning, ok := LiveRelay(podWith(corev1.ContainerState{}, img), img); !ok || isRunning {
		t.Fatal("a relay with no status yet should be found as starting")
	}
	if _, _, _, ok := LiveRelay(podWith(done, img), img); ok {
		t.Fatal("reused a terminated relay")
	}
}

func TestContainerState(t *testing.T) {
	name := NamePrefix + "abc"
	exited := podWith(corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 1, Message: "address in use"}}, img)
	if _, err := containerState(exited, name); !errors.Is(err, errExited) {
		t.Fatalf("got %v", err)
	}
	pull := podWith(corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "ImagePullBackOff"}}, img)
	if _, err := containerState(pull, name); err == nil || errors.Is(err, errExited) {
		t.Fatalf("got %v", err)
	}
	creating := podWith(corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "ContainerCreating"}}, img)
	if done, err := containerState(creating, name); done || err != nil {
		t.Fatalf("got %v %v", done, err)
	}
}

// The API's container status lags the container, so an answering relay is
// enough even while the status still says nothing.
func TestEnsureTrustsAnAnsweringRelay(t *testing.T) {
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "p", Namespace: "ns"},
		Spec: corev1.PodSpec{NodeName: "node"}, Status: corev1.PodStatus{Phase: corev1.PodPending}}
	cs := fake.NewClientset(pod)
	in := &Injector{Pods: cs.CoreV1().Pods("ns"), Image: img, IdleExit: time.Minute, Timeout: 5 * time.Second,
		Log: slog.New(slog.NewTextHandler(io.Discard, nil))}
	var probes atomic.Int32
	port, err := in.Ensure(context.Background(), "p", func(_ context.Context, port int) error {
		if probes.Add(1) < 3 {
			return errors.New("connection refused")
		}
		return nil
	})
	if err != nil || port == 0 {
		t.Fatalf("Ensure: port %d, %v", port, err)
	}
	if n := probes.Load(); n != 3 {
		t.Fatalf("%d probes, want 3", n)
	}
}

// TestEnsureInjects drives Ensure against a fake API that marks any new
// ephemeral container as running, and checks the spec it submitted.
func TestEnsureInjects(t *testing.T) {
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "p", Namespace: "ns"}, Status: corev1.PodStatus{Phase: corev1.PodRunning}}
	cs := fake.NewClientset(pod)
	cs.PrependReactor("update", "pods", func(a k8stesting.Action) (bool, runtime.Object, error) {
		if a.GetSubresource() != "ephemeralcontainers" {
			return false, nil, nil
		}
		p := a.(k8stesting.UpdateAction).GetObject().(*corev1.Pod).DeepCopy()
		for _, c := range p.Spec.EphemeralContainers {
			p.Status.EphemeralContainerStatuses = append(p.Status.EphemeralContainerStatuses,
				corev1.ContainerStatus{Name: c.Name, State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}})
		}
		return true, p, cs.Tracker().Update(corev1.SchemeGroupVersion.WithResource("pods"), p, "ns")
	})
	in := &Injector{Pods: cs.CoreV1().Pods("ns"), Image: img, IdleExit: time.Minute, Timeout: 5 * time.Second,
		Log: slog.New(slog.NewTextHandler(io.Discard, nil))}
	port, err := in.Ensure(context.Background(), "p", nil)
	if err != nil {
		t.Fatal(err)
	}
	got, _ := cs.CoreV1().Pods("ns").Get(context.Background(), "p", metav1.GetOptions{})
	if p, _, _, ok := LiveRelay(got, img); !ok || p != port {
		t.Fatalf("relay not recorded: port %d, found %d %v", port, p, ok)
	}
	sc := got.Spec.EphemeralContainers[0].SecurityContext
	if !*sc.RunAsNonRoot || *sc.AllowPrivilegeEscalation || sc.Capabilities.Drop[0] != "ALL" {
		t.Fatalf("security context not restricted: %+v", sc)
	}
	if again, err := in.Ensure(context.Background(), "p", nil); err != nil || again != port {
		t.Fatalf("second Ensure: %d %v, want reuse of %d", again, err, port)
	}
}
