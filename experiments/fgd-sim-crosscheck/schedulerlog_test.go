package main

import (
	"bytes"
	"os"
	"strings"
	"testing"

	"k8s.io/klog/v2"
)

const scoredNodeLine = `"Plugin scored node for pod"`

func captureKubeSchedulerLog(t *testing.T) func() string {
	t.Helper()
	var buf bytes.Buffer
	klog.LogToStderr(false)
	klog.SetOutput(&buf)
	t.Cleanup(func() {
		klog.Flush()
		klog.SetOutput(os.Stderr)
		klog.LogToStderr(true)
	})
	return func() string {
		klog.Flush()
		return buf.String()
	}
}

func TestRun_SchedulerLogVerbosityTenMakesTheKubeSchedulerLogTheScoreEveryPluginGaveEveryNode(t *testing.T) {
	logged := captureKubeSchedulerLog(t)

	_, code, stderr := runOnSmallInput(t, "--schedulers=bestfit", "--scheduler-log-verbosity=10")

	if code != 0 {
		t.Fatalf("exit code = %d, want 0 (stderr: %s)", code, stderr)
	}
	if got := logged(); !strings.Contains(got, scoredNodeLine) || !strings.Contains(got, `plugin="BestFitScore"`) {
		t.Errorf("the kube-scheduler's log (%d bytes) has no line of BestFit's score plugin scoring a node", len(got))
	}
}
