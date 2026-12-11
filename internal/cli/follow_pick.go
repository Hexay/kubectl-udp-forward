package cli

import (
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/kubectl/pkg/util/podutils"
)

func alive(p *corev1.Pod) bool {
	return p != nil && p.DeletionTimestamp == nil && p.Status.Phase == corev1.PodRunning
}

func ready(p *corev1.Pod) bool { return alive(p) && podutils.IsPodReady(p) }

// warmable pods can take a relay: running ones, and scheduled ones still
// starting, since the kubelet starts ephemeral containers before the pod's
// own. A standby injected that early is up before the pod turns ready.
func warmable(p *corev1.Pod) bool {
	return alive(p) || (p != nil && p.DeletionTimestamp == nil && p.Status.Phase == corev1.PodPending && p.Spec.NodeName != "")
}

// supersedes reports whether a belongs to a newer workload revision than b:
// in a rollout b is about to be deleted, so traffic moves to a before that.
func supersedes(a, b *corev1.Pod) bool {
	ra, rb := revision(a), revision(b)
	return ra != "" && rb != "" && ra != rb && a.CreationTimestamp.After(b.CreationTimestamp.Time)
}

// revision is the workload revision a pod belongs to, "" when it has none.
func revision(p *corev1.Pod) string {
	if h, ok := p.Labels["pod-template-hash"]; ok {
		return h
	}
	return p.Labels["controller-revision-hash"]
}

// pickPod chooses where the next relay goes, among warmable pods not in skip.
// The newest revision wins (in a rollout, the pods that will remain); with
// needReady a ready pod beats any unready one, as the pick may have to take
// over at once. Between otherwise equal pods it keeps the one named keep, so
// a stable set of pods does not churn relays, then prefers the newest.
func pickPod(pods []*corev1.Pod, skip map[string]bool, keep string, needReady bool) *corev1.Pod {
	revNewest := map[string]time.Time{}
	var cands []*corev1.Pod
	for _, p := range pods {
		if skip[p.Name] || !warmable(p) {
			continue
		}
		cands = append(cands, p)
		if t := p.CreationTimestamp.Time; t.After(revNewest[revision(p)]) {
			revNewest[revision(p)] = t
		}
	}
	better := func(a, b *corev1.Pod) bool {
		if ra, rb := needReady && ready(a), needReady && ready(b); ra != rb {
			return ra
		}
		if ta, tb := revNewest[revision(a)], revNewest[revision(b)]; !ta.Equal(tb) {
			return ta.After(tb)
		}
		if a.Name == keep || b.Name == keep {
			return a.Name == keep
		}
		if ca, cb := a.CreationTimestamp.Time, b.CreationTimestamp.Time; !ca.Equal(cb) {
			return ca.After(cb)
		}
		return a.Name < b.Name
	}
	var best *corev1.Pod
	for _, p := range cands {
		if best == nil || better(p, best) {
			best = p
		}
	}
	return best
}
