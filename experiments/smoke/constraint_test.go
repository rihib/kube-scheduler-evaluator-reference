package main

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/pfnet/kube-scheduler-evaluator/pkg/definition"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
)

// stateOfTwoZones is a cluster of one node in zone a and one in zone b, with one pending
// Pod whose nodeSelector is zone=a.
func stateOfTwoZones() definition.ClusterState {
	capacity := definition.NewResources(map[string]int64{"cpu": 4000})
	nodeA := definition.NewNode("node-a", capacity, 10, nil)
	nodeA.Labels = map[string]string{"zone": "a"}
	nodeB := definition.NewNode("node-b", capacity, 10, nil)
	nodeB.Labels = map[string]string{"zone": "b"}
	pod := definition.PendingPod{
		Key:          definition.PodKey{Namespace: "default", Name: "pinned"},
		Request:      definition.NewResources(map[string]int64{"cpu": 500}),
		NodeSelector: map[string]string{"zone": "a"},
	}
	return definition.NewClusterState(nil, []definition.Node{nodeA, nodeB}, []definition.PendingPod{pod})
}

// 配置の制約のシナリオは、zone=a と zone=b のノードを 1 台ずつ作り、nodeSelector
// zone=a を持つ Pod の ReplicaSet を 1 つ作る。
func TestConstraintEvents_CreateOneNodePerZoneAndAPodThatWantsZoneA(t *testing.T) {
	zones := map[string]bool{}
	var sets []*appsv1.ReplicaSet
	for _, e := range constraintEvents() {
		switch o := e.Object().(type) {
		case *corev1.Node:
			zones[o.Labels["zone"]] = true
		case *appsv1.ReplicaSet:
			sets = append(sets, o)
		}
	}

	if !zones["a"] || !zones["b"] || len(zones) != 2 {
		t.Errorf("node zones = %v, want exactly a and b", zones)
	}
	if len(sets) != 1 {
		t.Fatalf("ReplicaSets = %d, want 1", len(sets))
	}
	if got := sets[0].Spec.Template.Spec.NodeSelector; len(got) != 1 || got["zone"] != "a" {
		t.Errorf("nodeSelector = %v, want zone=a", got)
	}
	if !hasKey(sets[0].Spec.Template.Annotations, "execution-duration") {
		t.Errorf("annotations = %v, want an execution duration so the Pod completes", sets[0].Spec.Template.Annotations)
	}
}

// 制約を見るスケジューラは、nodeSelector に合う zone=a のノードに Pod を置く。
func TestZoneAwareScheduler_BindsThePodToTheNodeItsSelectorMatches(t *testing.T) {
	state := stateOfTwoZones()

	decisions, err := zoneAwareScheduler{}.Schedule(context.Background(), state)

	if err != nil {
		t.Fatalf("Schedule: %v", err)
	}
	want := definition.Bind{Pod: definition.PodKey{Namespace: "default", Name: "pinned"}, Node: "node-a"}
	if len(decisions) != 1 || decisions[0] != want {
		t.Errorf("decisions = %v, want [%v]", decisions, want)
	}
}

// 制約を見るスケジューラは、合うノードが無い Pod を置かずに待たせる。
func TestZoneAwareScheduler_LeavesAPodPendingWhenNoNodeMatches(t *testing.T) {
	state := stateOfTwoZones()
	state.Pending[0].NodeSelector = map[string]string{"zone": "c"}

	decisions, err := zoneAwareScheduler{}.Schedule(context.Background(), state)

	if err != nil || len(decisions) != 0 {
		t.Errorf("Schedule = %v, %v, want no decision", decisions, err)
	}
}

// 制約を無視するスケジューラは、zone=b のノードに置く決定を返す。その決定は Apply が
// 制約違反として断り、どの Pod のどの nodeSelector を破ったかがエラーでわかる。
func TestZoneBlindScheduler_BindsToZoneBAndApplyRefusesTheDecision(t *testing.T) {
	state := stateOfTwoZones()

	decisions, err := zoneBlindScheduler{}.Schedule(context.Background(), state)

	if err != nil || len(decisions) != 1 {
		t.Fatalf("Schedule = %v, %v, want one decision", decisions, err)
	}
	bind, ok := decisions[0].(definition.Bind)
	if !ok || bind.Node != "node-b" {
		t.Fatalf("decision = %v, want a Bind to node-b", decisions[0])
	}
	_, err = definition.Apply(state, bind)
	if !errors.Is(err, definition.ErrDoesNotFit) {
		t.Fatalf("Apply = %v, want ErrDoesNotFit", err)
	}
	for _, want := range []string{"default/pinned", "nodeSelector", "zone"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("Apply error = %q, want it to mention %q", err, want)
		}
	}
}
