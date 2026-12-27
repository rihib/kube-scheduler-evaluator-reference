package runner

import (
	"bytes"
	"context"
	"slices"
	"testing"

	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/adapter"
	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/alibaba"
	"github.com/pfnet/kube-scheduler-evaluator/pkg/definition"
	appsv1 "k8s.io/api/apps/v1"
	"k8s.io/utils/ptr"
)

func withPriority(e definition.Event, priority int32) definition.Event {
	e.Object().(*appsv1.ReplicaSet).Spec.Template.Spec.Priority = ptr.To(priority)
	return e
}

func TestRun_FGDDoesNotEvictARunningPodForAPodOfHigherPriority(t *testing.T) {
	store := &fakeRecordStore{}
	var stderr bytes.Buffer
	p := baseParams(store, &stderr, "fgd")
	p.Scenario = Scenario{Name: "test-input", Events: []definition.Event{
		gpuNode("node-0", 100000), withPriority(gpuJob("low", 1000, 1000), 0), withPriority(gpuJob("high", 1000, 1000), 100),
	}}
	p.Adapters = []adapter.Adapter{alibaba.Adapter{}}

	if code := Run(context.Background(), p); code != 0 || len(store.runs) != 1 {
		t.Fatalf("exit code = %d, runs = %d, want 0 and 1 (stderr: %s)", code, len(store.runs), stderr.String())
	}

	var completed []string
	for _, tr := range store.runs[0].transitions {
		if tr["operation"] == "complete" && tr["state"] == "instance_status" {
			completed = append(completed, tr["task_id"].(string))
		}
	}
	if want := []string{"default/low", "default/high"}; !slices.Equal(completed, want) {
		t.Errorf("tasks completed in the order %v, want %v: the pod of priority 100 waits until the pod of priority 0 has finished on the only GPU", completed, want)
	}
}
