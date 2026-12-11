// Package kube talks to the cluster: it injects the relay as an ephemeral
// container and opens port-forward streams to it.
package kube

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"strconv"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/apimachinery/pkg/watch"
	corev1client "k8s.io/client-go/kubernetes/typed/core/v1"
	watchtools "k8s.io/client-go/tools/watch"
	"k8s.io/client-go/util/retry"
	"k8s.io/utils/ptr"
)

const (
	NamePrefix   = "udp-forward-"
	listenPrefix = "--listen=127.0.0.1:"
	// Port range for the relay's loopback TCP listener; collisions retry.
	minPort, portSpan = 20000, 40000
	attempts          = 3
)

var errExited = errors.New("relay container exited")

type Injector struct {
	Pods     corev1client.PodInterface
	Image    string
	IdleExit time.Duration
	Timeout  time.Duration
	Log      *slog.Logger
}

// Probe reports whether a relay answers on the given loopback port of the pod.
type Probe func(ctx context.Context, port int) error

// probeEvery spaces out probes of a relay that is still starting.
const probeEvery = 100 * time.Millisecond

// Ensure returns the loopback TCP port of a running relay in the pod. It
// reuses one started by another run with the same image, or injects a new
// ephemeral container. A relay that is still starting is waited for until
// probe (optional) succeeds or the API reports it running, whichever is first. Ephemeral containers
// cannot be removed, so each injection leaves a terminated container in the
// pod spec once it idles out.
func (in *Injector) Ensure(ctx context.Context, podName string, probe Probe) (int, error) {
	pod, err := in.Pods.Get(ctx, podName, metav1.GetOptions{})
	if err != nil {
		return 0, err
	}
	// a scheduled pod that is still starting can already run the relay
	if ph := pod.Status.Phase; ph != corev1.PodRunning && (ph != corev1.PodPending || pod.Spec.NodeName == "") {
		return 0, fmt.Errorf("pod %s is %s, not Running", podName, ph)
	}
	wait := func(name string, port int) error {
		var up func(context.Context) error
		if probe != nil {
			up = func(ctx context.Context) error { return probe(ctx, port) }
		}
		return in.waitRunning(ctx, podName, name, up)
	}
	if port, name, running, ok := LiveRelay(pod, in.Image); ok {
		in.Log.Info("reusing relay", "container", name, "port", port)
		// one that another run just injected may still be starting
		if running || wait(name, port) == nil {
			return port, nil
		}
	}
	for i := range attempts {
		port := minPort + rand.IntN(portSpan)
		name := NamePrefix + strconv.FormatUint(rand.Uint64()%(36*36*36*36*36), 36)
		in.Log.Info("injecting relay", "container", name, "image", in.Image, "port", port)
		if err := in.add(ctx, podName, RelayContainer(name, in.Image, port, in.IdleExit)); err != nil {
			return 0, fmt.Errorf("adding ephemeral container (needs patch on pods/ephemeralcontainers): %w", err)
		}
		err := wait(name, port)
		if err == nil {
			return port, nil
		}
		if !errors.Is(err, errExited) || i == attempts-1 {
			return 0, err
		}
		in.Log.Warn("relay exited, retrying on another port", "err", err)
	}
	panic("unreachable")
}

func (in *Injector) add(ctx context.Context, podName string, c corev1.EphemeralContainer) error {
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		pod, err := in.Pods.Get(ctx, podName, metav1.GetOptions{})
		if err != nil {
			return err
		}
		pod.Spec.EphemeralContainers = append(pod.Spec.EphemeralContainers, c)
		_, err = in.Pods.UpdateEphemeralContainers(ctx, podName, pod, metav1.UpdateOptions{})
		return err
	})
}

func (in *Injector) waitRunning(ctx context.Context, podName, name string, up func(context.Context) error) error {
	ctx, cancel := context.WithTimeout(ctx, in.Timeout)
	defer cancel()
	answered := make(chan struct{})
	if up != nil {
		go func() {
			for up(ctx) != nil {
				select {
				case <-ctx.Done():
					return
				case <-time.After(probeEvery):
				}
			}
			close(answered)
			cancel()
		}()
	}
	_, err := watchtools.UntilWithSync(ctx, PodListWatch(in.Pods, podName, ""), &corev1.Pod{}, nil, func(e watch.Event) (bool, error) {
		pod, ok := e.Object.(*corev1.Pod)
		if !ok || pod.Name != podName {
			return false, nil
		}
		if e.Type == watch.Deleted {
			return false, fmt.Errorf("pod %s was deleted", podName)
		}
		return containerState(pod, name)
	})
	select {
	case <-answered:
		return nil
	default:
	}
	if wait.Interrupted(err) || errors.Is(err, context.DeadlineExceeded) {
		return fmt.Errorf("relay container %s not running after %s", name, in.Timeout)
	}
	return err
}

// containerState reports whether the named ephemeral container is running,
// or a terminal error if it exited or cannot start.
func containerState(pod *corev1.Pod, name string) (bool, error) {
	for _, st := range pod.Status.EphemeralContainerStatuses {
		if st.Name != name {
			continue
		}
		switch {
		case st.State.Running != nil:
			return true, nil
		case st.State.Terminated != nil:
			t := st.State.Terminated
			return false, fmt.Errorf("%w (code %d, %s): %s", errExited, t.ExitCode, t.Reason, t.Message)
		case st.State.Waiting != nil && fatalWaiting[st.State.Waiting.Reason]:
			return false, fmt.Errorf("relay container %s: %s: %s", name, st.State.Waiting.Reason, st.State.Waiting.Message)
		}
	}
	return false, nil
}

var fatalWaiting = map[string]bool{
	"ErrImagePull": true, "ImagePullBackOff": true, "InvalidImageName": true,
	"CreateContainerConfigError": true, "CreateContainerError": true,
}

// LiveRelay finds a relay container with the given image that has not exited
// and the port it listens on, preferring one the API reports running. A relay
// can be serving before the API says so, hence running is reported apart.
func LiveRelay(pod *corev1.Pod, image string) (port int, name string, running, ok bool) {
	statuses := map[string]corev1.ContainerState{}
	for _, st := range pod.Status.EphemeralContainerStatuses {
		statuses[st.Name] = st.State
	}
	for _, c := range pod.Spec.EphemeralContainers {
		st := statuses[c.Name]
		if !strings.HasPrefix(c.Name, NamePrefix) || c.Image != image || st.Terminated != nil || (ok && st.Running == nil) {
			continue
		}
		for _, a := range c.Args {
			if p, err := strconv.Atoi(strings.TrimPrefix(a, listenPrefix)); err == nil && strings.HasPrefix(a, listenPrefix) {
				port, name, running, ok = p, c.Name, st.Running != nil, true
			}
		}
		if running {
			break
		}
	}
	return port, name, running, ok
}

// RelayContainer is the ephemeral container spec; its security context passes
// Pod Security "restricted".
func RelayContainer(name, image string, port int, idleExit time.Duration) corev1.EphemeralContainer {
	return corev1.EphemeralContainer{EphemeralContainerCommon: corev1.EphemeralContainerCommon{
		Name:            name,
		Image:           image,
		ImagePullPolicy: corev1.PullIfNotPresent,
		Args:            []string{listenPrefix + strconv.Itoa(port), "--idle-exit=" + idleExit.String()},
		SecurityContext: &corev1.SecurityContext{
			RunAsNonRoot:             ptr.To(true),
			RunAsUser:                ptr.To[int64](65532),
			RunAsGroup:               ptr.To[int64](65532),
			AllowPrivilegeEscalation: ptr.To(false),
			ReadOnlyRootFilesystem:   ptr.To(true),
			Capabilities:             &corev1.Capabilities{Drop: []corev1.Capability{"ALL"}},
			SeccompProfile:           &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeRuntimeDefault},
		},
	}}
}
