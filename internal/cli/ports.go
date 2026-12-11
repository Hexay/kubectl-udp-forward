package cli

import (
	"fmt"
	"net"
	"net/netip"
	"strconv"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/kubectl/pkg/util"

	"github.com/Hexay/kubectl-udp-forward/internal/frame"
)

// portSpec is one forward. An empty Host means the pod's own loopback.
type portSpec struct {
	Local  uint16
	Host   string
	Remote uint16
	Proto  frame.Proto
}

func (p portSpec) remote() string {
	if p.Host == "" {
		return fmt.Sprintf("%d/%s", p.Remote, p.Proto)
	}
	return fmt.Sprintf("%s/%s", net.JoinHostPort(p.Host, strconv.Itoa(int(p.Remote))), p.Proto)
}

// parsePort accepts [LOCAL:][HOST:]REMOTE[/udp|/tcp]. LOCAL may be empty for a
// random local port and defaults to REMOTE. HOST is a name or IP reached from
// the pod, with IPv6 in brackets. Without HOST, REMOTE may be a port name.
func parsePort(s string) (portArg, error) {
	spec, proto, hasProto := strings.Cut(s, "/")
	p := portArg{portSpec: portSpec{Proto: frame.UDP}}
	switch proto = strings.ToLower(proto); {
	case !hasProto, proto == "udp":
	case proto == "tcp":
		p.Proto = frame.TCP
	default:
		return p, fmt.Errorf("protocol in %q: want udp or tcp", s)
	}
	local, host, remote := splitSpec(spec)
	var err error
	switch named := !isDigits(remote) && len(validation.IsValidPortName(remote)) == 0; {
	case named && host != "":
		return p, fmt.Errorf("remote port in %q: a port name works only for the target's own ports, not with a host", s)
	case named:
		p.name, p.localIsRemote = remote, local == remote
	default:
		if p.Remote, err = parseNum(remote, false); err != nil {
			return p, fmt.Errorf("remote port in %q: %w", s, err)
		}
	}
	if local != "" && !p.localIsRemote {
		if p.Local, err = parseNum(local, true); err != nil {
			return p, fmt.Errorf("local port in %q: %w", s, err)
		}
	}
	if host != "" {
		if p.Host, err = parseHost(host); err != nil {
			return p, fmt.Errorf("host in %q: %w", s, err)
		}
	}
	return p, nil
}

// splitSpec cuts [LOCAL:][HOST:]REMOTE. An empty local means a random port.
func splitSpec(spec string) (local, host, remote string) {
	i := strings.LastIndex(spec, ":")
	if i < 0 {
		return spec, "", spec
	}
	rest, remote := spec[:i], spec[i+1:]
	switch {
	case isDigits(rest):
		return rest, "", remote
	case strings.HasPrefix(rest, "["):
		return remote, rest, remote
	}
	if local, host, ok := strings.Cut(rest, ":"); ok {
		return local, host, remote
	}
	return remote, rest, remote
}

func isDigits(s string) bool {
	return strings.Trim(s, "0123456789") == ""
}

func parseHost(s string) (string, error) {
	if inner, ok := strings.CutPrefix(s, "["); ok {
		inner, ok = strings.CutSuffix(inner, "]")
		if _, err := netip.ParseAddr(inner); !ok || err != nil {
			return "", fmt.Errorf("%q is not a bracketed IP address", s)
		}
		return inner, nil
	}
	if isDigits(s) || len(s) > 253 || strings.ContainsAny(s, ":[] ") {
		return "", fmt.Errorf("%q is not a host name or IP address (IPv6 goes in brackets)", s)
	}
	return s, nil
}

func parseNum(s string, zeroOK bool) (uint16, error) {
	n, err := strconv.ParseUint(s, 10, 16)
	if err != nil {
		return 0, fmt.Errorf("%q is not a port number or name", s)
	}
	if n == 0 && !zeroOK {
		return 0, fmt.Errorf("port 0 is not forwardable")
	}
	return uint16(n), nil
}

// translateServicePorts maps service ports to the pod's target ports, as
// kubectl port-forward svc/NAME does, preferring the service port declared
// with the forward's protocol. Forwards to another host are left alone. warn
// is told when the service declares a port only with the other protocol.
func translateServicePorts(ports []portSpec, svc *corev1.Service, pod *corev1.Pod, warn func(string)) ([]portSpec, error) {
	out := make([]portSpec, len(ports))
	for i, p := range ports {
		out[i] = p
		if p.Host != "" {
			continue
		}
		byNumber, byProto := *svc, *svc
		byNumber.Spec.Ports, byProto.Spec.Ports = nil, nil
		for _, sp := range svc.Spec.Ports {
			if sp.Port != int32(p.Remote) {
				continue
			}
			byNumber.Spec.Ports = append(byNumber.Spec.Ports, sp)
			if strings.EqualFold(string(sp.Protocol), p.Proto.String()) || (sp.Protocol == "" && p.Proto == frame.TCP) {
				byProto.Spec.Ports = append(byProto.Spec.Ports, sp)
			}
		}
		lookup := byProto
		if len(byProto.Spec.Ports) == 0 && len(byNumber.Spec.Ports) > 0 {
			lookup = byNumber
			warn(fmt.Sprintf("service %s does not declare port %d as %s; forwarding %s to it anyway",
				svc.Name, p.Remote, strings.ToUpper(p.Proto.String()), strings.ToUpper(p.Proto.String())))
		}
		target, err := util.LookupContainerPortNumberByServicePort(lookup, *pod, int32(p.Remote))
		if err != nil {
			return nil, err
		}
		out[i].Remote = uint16(target)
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
