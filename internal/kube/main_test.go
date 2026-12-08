package kube

import (
	"os"
	"testing"
)

func TestMain(m *testing.M) {
	// the fake clientset cannot stream lists, which watches would wait on
	os.Setenv("KUBE_FEATURE_WatchListClient", "false")
	os.Exit(m.Run())
}
