package cli

import (
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/intstr"

	"github.com/Hexay/kubectl-udp-forward/internal/frame"
)

func TestParsePort(t *testing.T) {
	ok := map[string]portSpec{
		"53":                        {53, "", 53, frame.UDP},
		":53":                       {0, "", 53, frame.UDP},
		"8053:53":                   {8053, "", 53, frame.UDP},
		"0:5353":                    {0, "", 5353, frame.UDP},
		"65535:1":                   {65535, "", 1, frame.UDP},
		"53/udp":                    {53, "", 53, frame.UDP},
		"8053:53/tcp":               {8053, "", 53, frame.TCP},
		":443/TCP":                  {0, "", 443, frame.TCP},
		"10.0.0.10:53":              {53, "10.0.0.10", 53, frame.UDP},
		"5353:10.0.0.10:53":         {5353, "10.0.0.10", 53, frame.UDP},
		":kube-dns.kube-system:53":  {0, "kube-dns.kube-system", 53, frame.UDP},
		"5432:db.internal:5432/tcp": {5432, "db.internal", 5432, frame.TCP},
		"[fd00::10]:53":             {53, "fd00::10", 53, frame.UDP},
		"5353:[fd00::10]:53":        {5353, "fd00::10", 53, frame.UDP},
		":[::1]:53/tcp":             {0, "::1", 53, frame.TCP},
	}
	for in, want := range ok {
		got, err := parsePort(in)
		if err != nil || got.portSpec != want || got.name != "" {
			t.Errorf("%q: got %+v %v, want %+v", in, got, err, want)
		}
	}
	bad := []string{
		"", "0", "53:0", "Dns", "kube-dns:dns", "a-very-long-port-name", "70000", "1:2:3", "-1", "53/sctp", "53/",
		"host:", "fd00::10:53", "[nope]:53", "5353:[fd00::10:53", "a b:53", "x:host:53",
	}
	for _, in := range bad {
		if got, err := parsePort(in); err == nil {
			t.Errorf("%q: expected error, got %+v", in, got)
		}
	}
}

func TestNamedPorts(t *testing.T) {
	args := func(in ...string) []portArg {
		var out []portArg
		for _, s := range in {
			p, err := parsePort(s)
			if err != nil {
				t.Fatalf("%q: %v", s, err)
			}
			out = append(out, p)
		}
		return out
	}
	pod := &corev1.Pod{Spec: corev1.PodSpec{Containers: []corev1.Container{{Ports: []corev1.ContainerPort{
		{Name: "dns-tcp", ContainerPort: 5300, Protocol: corev1.ProtocolTCP},
		{Name: "dns", ContainerPort: 5353, Protocol: corev1.ProtocolUDP},
		{Name: "http", ContainerPort: 8080},
	}}}}}
	got, err := resolveNames(args("dns", ":dns-tcp/tcp", "9000:http", "53"), nil, pod)
	want := []portSpec{
		{5353, "", 5353, frame.UDP},
		{0, "", 5300, frame.TCP},
		{9000, "", 8080, frame.UDP},
		{53, "", 53, frame.UDP},
	}
	if err != nil || len(got) != len(want) {
		t.Fatalf("got %+v %v", got, err)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("pod port %d: got %+v, want %+v", i, got[i], want[i])
		}
	}
	if _, err := resolveNames(args("metrics"), nil, pod); err == nil {
		t.Error("unknown name: expected error")
	}

	svc := &corev1.Service{Spec: corev1.ServiceSpec{Ports: []corev1.ServicePort{
		{Name: "dns", Port: 53, Protocol: corev1.ProtocolUDP, TargetPort: intstr.FromString("dns")},
	}}}
	got, err = resolveNames(args("dns"), svc, pod)
	if err != nil || got[0] != (portSpec{53, "", 53, frame.UDP}) {
		t.Fatalf("service name: got %+v %v", got, err)
	}
	got, err = translateServicePorts(got, svc, pod, func(string) {})
	if err != nil || got[0] != (portSpec{53, "", 5353, frame.UDP}) {
		t.Fatalf("service target: got %+v %v", got, err)
	}
}

func TestTranslateServicePorts(t *testing.T) {
	svc := &corev1.Service{Spec: corev1.ServiceSpec{Ports: []corev1.ServicePort{
		{Port: 53, Protocol: corev1.ProtocolTCP, TargetPort: intstr.FromInt32(5300)},
		{Port: 53, Protocol: corev1.ProtocolUDP, TargetPort: intstr.FromInt32(5353)},
		{Port: 80, TargetPort: intstr.FromInt32(8080)},
	}}}
	var warnings []string
	warn := func(msg string) { warnings = append(warnings, msg) }
	in := []portSpec{
		{53, "", 53, frame.UDP},
		{0, "", 53, frame.TCP},
		{53, "10.0.0.10", 53, frame.UDP},
		{80, "", 80, frame.TCP},
	}
	got, err := translateServicePorts(in, svc, &corev1.Pod{}, warn)
	if err != nil {
		t.Fatal(err)
	}
	want := []portSpec{
		{53, "", 5353, frame.UDP},
		{0, "", 5300, frame.TCP},
		{53, "10.0.0.10", 53, frame.UDP},
		{80, "", 8080, frame.TCP},
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("port %d: got %+v, want %+v", i, got[i], want[i])
		}
	}
	if len(warnings) != 0 {
		t.Errorf("unexpected warnings: %q", warnings)
	}

	got, err = translateServicePorts([]portSpec{{80, "", 80, frame.UDP}}, svc, &corev1.Pod{}, warn)
	if err != nil || got[0].Remote != 8080 {
		t.Fatalf("got %+v %v", got, err)
	}
	if len(warnings) != 1 || !strings.Contains(warnings[0], "does not declare port 80 as UDP") {
		t.Errorf("warnings: %q", warnings)
	}
	if _, err := translateServicePorts([]portSpec{{1, "", 1, frame.UDP}}, svc, &corev1.Pod{}, warn); err == nil {
		t.Error("undeclared port: expected error")
	}
}
