package main

import (
	"strings"
	"testing"
)

const cpuOnlyPodRow = "openb-pod-0001,1000,1024,0,0,,LS,Running,0,1000,0\n"

func cpuOnlyPodNode(t *testing.T, r *fakeRun) string {
	t.Helper()
	cpuOnlyTask := ""
	for _, tr := range r.transitions {
		if tr["operation"] != "create_task" || tr["state"] != "instance_status" {
			continue
		}
		immutable, _ := tr["task_immutable"].(map[string]any)
		if _, asksForGPU := immutable["request_detail"]; !asksForGPU {
			cpuOnlyTask = tr["task_id"].(string)
		}
	}
	if cpuOnlyTask == "" {
		t.Fatalf("no task without a GPU request was created")
	}
	for _, tr := range r.transitions {
		if tr["operation"] == "assign_node" && tr["state"] == "assigned_node" && tr["task_id"] == cpuOnlyTask {
			return tr["after"].(string)
		}
	}
	t.Fatalf("the CPU-only task %s was not assigned to a node", cpuOnlyTask)
	return ""
}

func TestRun_FGDScoresACPUOnlyPodByTheFragmentationItsCPUCausesSoItAvoidsStrandingAGPU(t *testing.T) {
	nodes := nodesHeader +
		"openb-node-0000,1500,262144,1,V100M16\n" +
		"openb-node-0001,100000,262144,1,V100M16\n"

	for _, seed := range []string{"1", "2", "3", "4", "5", "6"} {
		got := cpuOnlyPodNode(t, runFGD(t, nodes, podsHeader+gpuPodRow+cpuOnlyPodRow, "--seed="+seed))
		if want := "openb-node-0001"; !strings.HasSuffix(got, "-"+want) {
			t.Errorf("seed %s: the CPU-only pod was placed on %s, want %s (placing it on node 0 leaves too little CPU for the GPU pod's class to use node 0's idle GPU)", seed, got, want)
		}
	}
}
