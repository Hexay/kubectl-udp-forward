package kube

import (
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
)

func TestRelayPodPatch(t *testing.T) {
	plain, err := RelayPod("img:1", time.Minute, nil)
	if err != nil || plain.Spec.Containers[0].Image != "img:1" || plain.Namespace != "" {
		t.Fatalf("plain: %+v %v", plain, err)
	}
	// YAML, and a container patched by name keeps its other fields
	pod, err := RelayPod("img:1", time.Minute, []byte(`
metadata:
  namespace: tools
  labels: {team: net}
spec:
  nodeSelector: {pool: debug}
  containers:
    - name: relay
      resources: {limits: {memory: 64Mi}}
`))
	if err != nil {
		t.Fatal(err)
	}
	c := pod.Spec.Containers[0]
	if pod.Namespace != "tools" || pod.Labels["team"] != "net" || pod.Labels["app.kubernetes.io/name"] == "" ||
		pod.Spec.NodeSelector["pool"] != "debug" || len(pod.Spec.Containers) != 1 || c.Image != "img:1" ||
		c.SecurityContext == nil || c.Resources.Limits.Memory().String() != "64Mi" {
		t.Fatalf("patched pod: %+v", pod)
	}
	if _, err := RelayPod("img:1", time.Minute, []byte("spec: [")); err == nil {
		t.Error("malformed patch: expected error")
	}
}

func TestRelayPodFailure(t *testing.T) {
	status := func(st corev1.ContainerState) *corev1.Pod {
		return &corev1.Pod{Status: corev1.PodStatus{ContainerStatuses: []corev1.ContainerStatus{{State: st}}}}
	}
	if err := RelayPodFailure(status(corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "ContainerCreating"}})); err != nil {
		t.Errorf("starting pod: %v", err)
	}
	if err := RelayPodFailure(status(corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "ImagePullBackOff"}})); err == nil {
		t.Error("image pull failure: expected error")
	}
	if err := RelayPodFailure(status(corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 1}})); err == nil {
		t.Error("exited relay: expected error")
	}
}
