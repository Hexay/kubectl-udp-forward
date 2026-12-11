package cli

import (
	"os"
	"path/filepath"
	"reflect"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// With a relay outside the pods, forwards must aim at whichever pod is in use.
func TestPodHostFollowsTheSwitch(t *testing.T) {
	f, cs, _ := newFollower(t, "app=echo", readyPod("p1", true), readyPod("p2", true))
	f.hostOf = func(pod string) string { return "ip-of-" + pod }
	run(t, f, cs)
	if got := f.podHost(); got != "ip-of-p1" {
		t.Fatalf("host %q before the switch", got)
	}
	cs.CoreV1().Pods("ns").Delete(t.Context(), "p1", metav1.DeleteOptions{})
	eventually(t, "host of the replacement", func() bool { return f.podHost() == "ip-of-p2" })
}

// Flows through a shared relay are bound to one pod's address, so leaving
// that pod must end them without touching the relay's connection.
func TestSharedStreamsCloseEndsOnlyItsOwnFlows(t *testing.T) {
	relay := &stubOpener{}
	a, b := newSharedStreams(relay), newSharedStreams(relay)
	fromA, _ := a.Open(t.Context())
	fromB, _ := b.Open(t.Context())
	a.Close()
	if _, err := fromA.Read(make([]byte, 1)); err == nil {
		t.Error("a flow of the closed lender is still open")
	}
	if relay.closed.Load() {
		t.Error("the shared relay connection was closed")
	}
	go relay.peers[1].Write([]byte("x"))
	if _, err := fromB.Read(make([]byte, 1)); err != nil {
		t.Errorf("another lender's flow: %v", err)
	}
	if _, err := a.Open(t.Context()); err == nil {
		t.Error("a closed lender still opens flows")
	}
}

func writeFile(t *testing.T, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "targets.txt")
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestReadTargets(t *testing.T) {
	got, err := readTargets(writeFile(t, `# comment

svc/statsd 8125
-n kube-system svc/kube-dns 5353:dns 5353:dns-tcp/tcp
  --namespace=game deploy/server :7777
`))
	want := []target{
		{"", []string{"svc/statsd", "8125"}},
		{"kube-system", []string{"svc/kube-dns", "5353:dns", "5353:dns-tcp/tcp"}},
		{"game", []string{"deploy/server", ":7777"}},
	}
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("got %+v %v", got, err)
	}
	for _, bad := range []string{"", "# only a comment\n", "svc/statsd\n", "-n\n", "-n ns svc/x\n", "--address 0.0.0.0 svc/x 1\n"} {
		if got, err := readTargets(writeFile(t, bad)); err == nil {
			t.Errorf("%q: expected error, got %+v", bad, got)
		}
	}
}

func TestTargetAndPatchFlags(t *testing.T) {
	if _, err := (&options{file: "x"}).targets([]string{"pod/a", "1"}); err == nil {
		t.Error("-f with arguments: expected error")
	}
	if _, err := (&options{}).targets([]string{"pod/a"}); err == nil {
		t.Error("no port: expected error")
	}
	if _, err := (&options{patch: "{}"}).relayPatch(); err == nil {
		t.Error("patch without --relay-pod: expected error")
	}
	if _, err := (&options{relayPod: true, patch: "{}", patchFile: "x"}).relayPatch(); err == nil {
		t.Error("both patch flags: expected error")
	}
	if p, err := (&options{relayPod: true, patch: "{}"}).relayPatch(); err != nil || string(p) != "{}" {
		t.Errorf("patch: got %q %v", p, err)
	}
}
