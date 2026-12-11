package cli

import (
	"fmt"

	corev1 "k8s.io/api/core/v1"
)

// portArg is a port argument as typed. A named remote port is resolved
// against the target by resolveNames; until then Remote is 0.
type portArg struct {
	portSpec
	name string
	// localIsRemote: no local port was given, so it is the resolved remote.
	localIsRemote bool
}

// resolveNames turns named ports into numbers: a service port name for a
// service target (svc non-nil), else a container port name in the pod. Names
// are unique within either, so the declared protocol is not consulted.
func resolveNames(args []portArg, svc *corev1.Service, pod *corev1.Pod) ([]portSpec, error) {
	out := make([]portSpec, len(args))
	for i, a := range args {
		out[i] = a.portSpec
		if a.name == "" {
			continue
		}
		var found int32
		pick := func(name string, port int32) {
			if name == a.name {
				found = port
			}
		}
		owner := "pod " + pod.Name
		if svc != nil {
			owner = "service " + svc.Name
			for _, sp := range svc.Spec.Ports {
				pick(sp.Name, sp.Port)
			}
		} else {
			for _, c := range pod.Spec.Containers {
				for _, cp := range c.Ports {
					pick(cp.Name, cp.ContainerPort)
				}
			}
		}
		if found == 0 {
			return nil, fmt.Errorf("%s has no port named %q", owner, a.name)
		}
		out[i].Remote = uint16(found)
		if a.localIsRemote {
			out[i].Local = out[i].Remote
		}
	}
	return out, nil
}
