package cli

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	corev1client "k8s.io/client-go/kubernetes/typed/core/v1"
	"k8s.io/client-go/rest"
	"k8s.io/utils/ptr"

	"github.com/Hexay/kubectl-udp-forward/internal/kube"
)

const (
	relayProbeEvery = 100 * time.Millisecond
	podIPEvery      = 200 * time.Millisecond
)

// relayPod runs one standalone relay pod and reaches target pods from it by
// pod IP, for --relay-pod. Nothing is added to the targets, so any runtime
// works, but listeners bound to the target's loopback are out of reach. The
// relay pod is created on first use, replaced if it dies, and deleted by Close.
type relayPod struct {
	relays   corev1client.PodInterface
	targets  corev1client.PodInterface
	config   *rest.Config
	client   rest.Interface
	ns       string
	template *corev1.Pod
	timeout  time.Duration
	log      *slog.Logger

	mu      sync.Mutex
	name    string
	streams *kube.PodStreams
	ips     map[string]string
}

// connect is a follower.connect: it waits for the target pod's IP and makes
// sure the relay pod is up.
func (r *relayPod) connect(ctx context.Context, pod string) (streamOpener, error) {
	ctx, cancel := context.WithTimeout(ctx, r.timeout)
	defer cancel()
	ip, err := r.podIP(ctx, pod)
	if err != nil {
		return nil, err
	}
	s, err := r.ensure(ctx)
	if err != nil {
		return nil, err
	}
	r.mu.Lock()
	r.ips[pod] = ip
	r.mu.Unlock()
	return newSharedStreams(s), nil
}

// hostOf is the address forwards to pod's own ports go to.
func (r *relayPod) hostOf(pod string) string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.ips[pod]
}

func (r *relayPod) podIP(ctx context.Context, name string) (string, error) {
	for {
		pod, err := r.targets.Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			return "", err
		}
		if pod.Status.PodIP != "" {
			return pod.Status.PodIP, nil
		}
		select {
		case <-ctx.Done():
			return "", fmt.Errorf("pod %s has no IP yet: %w", name, ctx.Err())
		case <-time.After(podIPEvery):
		}
	}
}

func (r *relayPod) ensure(ctx context.Context) (*kube.PodStreams, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.streams != nil {
		if r.streams.Ping(ctx, kube.RelayPodPort) == nil {
			return r.streams, nil
		}
		r.log.Warn("relay pod stopped answering, replacing it", "pod", r.name)
		r.remove()
	}
	pod, err := r.relays.Create(ctx, r.template.DeepCopy(), metav1.CreateOptions{})
	if err != nil {
		return nil, fmt.Errorf("creating relay pod (needs create on pods): %w", err)
	}
	r.name = pod.Name
	r.streams = &kube.PodStreams{
		Config: r.config, URL: kube.PortForwardURL(r.client, r.ns, pod.Name), Port: kube.RelayPodPort,
	}
	r.log.Info("created relay pod", "pod", pod.Name, "namespace", r.ns)
	if err := r.waitUp(ctx); err != nil {
		r.remove()
		return nil, err
	}
	return r.streams, nil
}

func (r *relayPod) waitUp(ctx context.Context) error {
	var checked time.Time
	for {
		if r.streams.Ping(ctx, kube.RelayPodPort) == nil {
			return nil
		}
		// a ping can take its whole timeout, so pace the status check by time
		if time.Since(checked) >= time.Second {
			checked = time.Now()
			pod, err := r.relays.Get(ctx, r.name, metav1.GetOptions{})
			if err != nil {
				return fmt.Errorf("relay pod %s: %w", r.name, err)
			}
			if err := kube.RelayPodFailure(pod); err != nil {
				return err
			}
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("relay pod %s is not up: %w", r.name, ctx.Err())
		case <-time.After(relayProbeEvery):
		}
	}
}

// remove deletes the relay pod; the caller holds mu.
func (r *relayPod) remove() {
	if r.streams == nil {
		return
	}
	r.streams.Close()
	r.streams = nil
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	err := r.relays.Delete(ctx, r.name, metav1.DeleteOptions{GracePeriodSeconds: ptr.To[int64](0)})
	if err != nil && !apierrors.IsNotFound(err) {
		r.log.Warn("deleting relay pod", "pod", r.name, "err", err)
	}
}

func (r *relayPod) Close() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.remove()
}
