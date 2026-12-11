package kube

import (
	"encoding/json"
	"fmt"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/strategicpatch"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/yaml"
)

// RelayPodPort is the relay's loopback TCP port in a relay pod, which has no
// other containers to collide with.
const RelayPodPort = 20000

// RelayPod is a standalone relay pod, for targets that cannot take an
// ephemeral container. It passes Pod Security "restricted". patch, optional,
// is a strategic merge patch in JSON or YAML applied to the pod.
func RelayPod(image string, idleExit time.Duration, patch []byte) (*corev1.Pod, error) {
	c := RelayContainer("relay", image, RelayPodPort, idleExit).EphemeralContainerCommon
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			GenerateName: NamePrefix + "relay-",
			Labels:       map[string]string{"app.kubernetes.io/name": "udp-forward-relay"},
		},
		Spec: corev1.PodSpec{
			RestartPolicy:                 corev1.RestartPolicyNever,
			AutomountServiceAccountToken:  ptr.To(false),
			EnableServiceLinks:            ptr.To(false),
			TerminationGracePeriodSeconds: ptr.To[int64](0),
			SecurityContext: &corev1.PodSecurityContext{
				RunAsNonRoot:   ptr.To(true),
				SeccompProfile: &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeRuntimeDefault},
			},
			Containers: []corev1.Container{{
				Name: c.Name, Image: c.Image, ImagePullPolicy: c.ImagePullPolicy,
				Args: c.Args, SecurityContext: c.SecurityContext,
			}},
		},
	}
	if len(patch) == 0 {
		return pod, nil
	}
	patchJSON, err := yaml.YAMLToJSON(patch)
	if err != nil {
		return nil, fmt.Errorf("relay pod patch: %w", err)
	}
	orig, err := json.Marshal(pod)
	if err != nil {
		return nil, err
	}
	merged, err := strategicpatch.StrategicMergePatch(orig, patchJSON, corev1.Pod{})
	if err != nil {
		return nil, fmt.Errorf("relay pod patch: %w", err)
	}
	patched := &corev1.Pod{}
	if err := json.Unmarshal(merged, patched); err != nil {
		return nil, fmt.Errorf("relay pod patch: %w", err)
	}
	return patched, nil
}

// RelayPodFailure reports why a relay pod will never serve, nil while it
// still may.
func RelayPodFailure(pod *corev1.Pod) error {
	for _, st := range pod.Status.ContainerStatuses {
		switch {
		case st.State.Terminated != nil:
			t := st.State.Terminated
			return fmt.Errorf("%w (code %d, %s): %s", errExited, t.ExitCode, t.Reason, t.Message)
		case st.State.Waiting != nil && fatalWaiting[st.State.Waiting.Reason]:
			return fmt.Errorf("relay pod %s: %s: %s", pod.Name, st.State.Waiting.Reason, st.State.Waiting.Message)
		}
	}
	if ph := pod.Status.Phase; ph == corev1.PodFailed || ph == corev1.PodSucceeded {
		return fmt.Errorf("relay pod %s is %s: %s", pod.Name, ph, pod.Status.Message)
	}
	return nil
}
