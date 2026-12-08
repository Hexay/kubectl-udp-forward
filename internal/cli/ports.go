package cli

import (
	"fmt"
	"strconv"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/kubectl/pkg/util"
)

type portPair struct{ Local, Remote uint16 }

// parsePort accepts kubectl port-forward's forms: REMOTE, :REMOTE (random
// local port) and LOCAL:REMOTE.
func parsePort(s string) (portPair, error) {
	local, remote, found := strings.Cut(s, ":")
	if !found {
		local, remote = s, s
	}
	r, err := parseNum(remote, false)
	if err != nil {
		return portPair{}, fmt.Errorf("remote port in %q: %w", s, err)
	}
	if local == "" {
		return portPair{Remote: r}, nil
	}
	l, err := parseNum(local, true)
	if err != nil {
		return portPair{}, fmt.Errorf("local port in %q: %w", s, err)
	}
	return portPair{Local: l, Remote: r}, nil
}

func parseNum(s string, zeroOK bool) (uint16, error) {
	n, err := strconv.ParseUint(s, 10, 16)
	if err != nil {
		return 0, fmt.Errorf("%q is not a port number", s)
	}
	if n == 0 && !zeroOK {
		return 0, fmt.Errorf("port 0 is not forwardable")
	}
	return uint16(n), nil
}

// translateServicePorts maps service ports to the pod's target ports, as
// kubectl port-forward svc/NAME does.
func translateServicePorts(ports []portPair, svc *corev1.Service, pod *corev1.Pod) ([]portPair, error) {
	out := make([]portPair, len(ports))
	for i, p := range ports {
		target, err := util.LookupContainerPortNumberByServicePort(*svc, *pod, int32(p.Remote))
		if err != nil {
			return nil, err
		}
		out[i] = portPair{Local: p.Local, Remote: uint16(target)}
	}
	return out, nil
}

// listenAddresses expands "localhost" the way kubectl does: IPv4 and IPv6
// loopback, where IPv6 is best effort.
func listenAddresses(addrs []string) (required, optional []string) {
	for _, a := range addrs {
		if a == "localhost" {
			required = append(required, "127.0.0.1")
			optional = append(optional, "::1")
			continue
		}
		required = append(required, a)
	}
	return required, optional
}
