package cli

import (
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
)

func TestParsePort(t *testing.T) {
	ok := map[string]portPair{
		"53":       {53, 53},
		":53":      {0, 53},
		"8053:53":  {8053, 53},
		"0:5353":   {0, 5353},
		"65535:1":  {65535, 1},
	}
	for in, want := range ok {
		got, err := parsePort(in)
		if err != nil || got != want {
			t.Errorf("%q: got %+v %v, want %+v", in, got, err, want)
		}
	}
	for _, in := range []string{"", "0", "53:0", "dns", "70000", "1:2:3", "-1"} {
		if _, err := parsePort(in); err == nil {
			t.Errorf("%q: expected error", in)
		}
	}
}

func TestTranslateServicePorts(t *testing.T) {
	svc := &corev1.Service{Spec: corev1.ServiceSpec{Ports: []corev1.ServicePort{
		{Port: 53, Protocol: corev1.ProtocolUDP, TargetPort: intstr.FromInt32(5353)},
	}}}
	got, err := translateServicePorts([]portPair{{53, 53}, {0, 53}}, svc, &corev1.Pod{})
	if err != nil {
		t.Fatal(err)
	}
	if got[0] != (portPair{53, 5353}) || got[1] != (portPair{0, 5353}) {
		t.Fatalf("got %+v", got)
	}
}
