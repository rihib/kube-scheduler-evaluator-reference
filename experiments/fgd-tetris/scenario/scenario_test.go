package scenario

import (
	"encoding/json"
	"fmt"
	"math"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/alibaba"
	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/consts"
	"github.com/pfnet/kube-scheduler-evaluator/pkg/definition"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
)

const nodesCSVHeader = "sn,cpu_milli,memory_mib,gpu,model\n"
const podsCSVHeader = "name,cpu_milli,memory_mib,num_gpu,gpu_milli,gpu_spec,qos,pod_phase,creation_time,deletion_time,scheduled_time\n"

func countEventsByType(events []definition.Event, eventType definition.EventType, isNode func(any) bool) int {
	count := 0
	for _, e := range events {
		if e.EventType() == eventType && isNode(e.Object()) {
			count++
		}
	}
	return count
}

func isNodeObject(o any) bool {
	_, ok := o.(*corev1.Node)
	return ok
}

func jobCreateByName(events []definition.Event, name string) *appsv1.ReplicaSet {
	for _, e := range events {
		if e.EventType() != definition.EventTypeCreate {
			continue
		}
		job, ok := e.Object().(*appsv1.ReplicaSet)
		if !ok || job.Name != name {
			continue
		}
		return job
	}
	return nil
}

func jobCreateNames(events []definition.Event) []string {
	var names []string
	for _, e := range events {
		if e.EventType() != definition.EventTypeCreate {
			continue
		}
		job, ok := e.Object().(*appsv1.ReplicaSet)
		if !ok {
			continue
		}
		names = append(names, job.Name)
	}
	return names
}

func nodeCreateByName(events []definition.Event, name string) *corev1.Node {
	for _, e := range events {
		if e.EventType() != definition.EventTypeCreate {
			continue
		}
		node, ok := e.Object().(*corev1.Node)
		if !ok || node.Name != name {
			continue
		}
		return node
	}
	return nil
}

func nodeCreateNames(events []definition.Event) []string {
	var names []string
	for _, e := range events {
		if e.EventType() != definition.EventTypeCreate {
			continue
		}
		node, ok := e.Object().(*corev1.Node)
		if !ok {
			continue
		}
		names = append(names, node.Name)
	}
	return names
}

func approxEqual(a, b, epsilon float64) bool {
	diff := a - b
	if diff < 0 {
		diff = -diff
	}
	return diff <= epsilon
}

func TestBuild_ShrinksEachShapeIndependently(t *testing.T) {
	var nodesCSV strings.Builder
	nodesCSV.WriteString(nodesCSVHeader)
	for i := 0; i < 10; i++ {
		fmt.Fprintf(&nodesCSV, "shape-a-%02d,1000,1024,1,\n", i)
	}
	for i := 0; i < 4; i++ {
		fmt.Fprintf(&nodesCSV, "shape-b-%02d,2000,2048,1,\n", i)
	}
	podsCSV := strings.NewReader(podsCSVHeader)

	events, summary, err := Build(strings.NewReader(nodesCSV.String()), podsCSV, 1, 1.0, 0.5)
	if err != nil {
		t.Fatalf("Build returned error: %v", err)
	}

	if summary.SelectedNodeCount != 7 {
		t.Errorf("SelectedNodeCount = %d, want 7 (round(10*0.5)=5 + round(4*0.5)=2)", summary.SelectedNodeCount)
	}
	if got := countEventsByType(events, definition.EventTypeCreate, isNodeObject); got != 7 {
		t.Errorf("node create events = %d, want 7", got)
	}
	if len(summary.NodeShapes) != 2 {
		t.Fatalf("NodeShapes = %+v, want 2 shapes", summary.NodeShapes)
	}
	counts := map[int64]int{}
	for _, shape := range summary.NodeShapes {
		counts[shape.CPUMilli] = shape.Count
	}
	if counts[1000] != 5 {
		t.Errorf("shape cpu=1000 count = %d, want 5", counts[1000])
	}
	if counts[2000] != 2 {
		t.Errorf("shape cpu=2000 count = %d, want 2", counts[2000])
	}
}

func TestBuild_KeepsAtLeastOneNodePerShape(t *testing.T) {
	var nodesCSV strings.Builder
	nodesCSV.WriteString(nodesCSVHeader)
	for i := 0; i < 3; i++ {
		fmt.Fprintf(&nodesCSV, "node-%02d,1000,1024,1,\n", i)
	}
	podsCSV := strings.NewReader(podsCSVHeader)

	_, summary, err := Build(strings.NewReader(nodesCSV.String()), podsCSV, 1, 1.0, 0.05)
	if err != nil {
		t.Fatalf("Build returned error: %v", err)
	}

	if summary.SelectedNodeCount != 1 {
		t.Errorf("SelectedNodeCount = %d, want 1 (round(3*0.05)=0, clamped to 1)", summary.SelectedNodeCount)
	}
}

func TestBuild_SameGPUDifferentCPUMemoryAreDifferentShapes(t *testing.T) {
	nodesCSV := strings.NewReader(nodesCSVHeader +
		"node-small,16000,131072,2,P100\n" +
		"node-large,32000,262144,2,P100\n")
	podsCSV := strings.NewReader(podsCSVHeader)

	_, summary, err := Build(nodesCSV, podsCSV, 1, 1.0, 1.0)
	if err != nil {
		t.Fatalf("Build returned error: %v", err)
	}

	if len(summary.NodeShapes) != 2 {
		t.Errorf("NodeShapes = %+v, want 2 (same GPU/model but different CPU/memory)", summary.NodeShapes)
	}
}

func TestBuild_SameSeedProducesSameNodeSelection(t *testing.T) {
	var nodesCSV strings.Builder
	nodesCSV.WriteString(nodesCSVHeader)
	for i := 0; i < 5; i++ {
		fmt.Fprintf(&nodesCSV, "node-%02d,1000,1024,1,\n", i)
	}
	podsCSV := strings.NewReader(podsCSVHeader)

	events1, _, err := Build(strings.NewReader(nodesCSV.String()), strings.NewReader(podsCSVHeader), 42, 1.0, 0.4)
	if err != nil {
		t.Fatalf("Build returned error: %v", err)
	}
	events2, _, err := Build(strings.NewReader(nodesCSV.String()), podsCSV, 42, 1.0, 0.4)
	if err != nil {
		t.Fatalf("Build returned error: %v", err)
	}

	names1 := nodeCreateNames(events1)
	names2 := nodeCreateNames(events2)
	if !slices.Equal(names1, names2) {
		t.Errorf("same seed produced different node selections: %v vs %v", names1, names2)
	}
}

func TestBuild_DifferentSeedsProduceDifferentNodeSelection(t *testing.T) {
	var nodesCSV strings.Builder
	nodesCSV.WriteString(nodesCSVHeader)
	for i := 0; i < 5; i++ {
		fmt.Fprintf(&nodesCSV, "node-%02d,1000,1024,1,\n", i)
	}

	eventsSeed1, _, err := Build(strings.NewReader(nodesCSV.String()), strings.NewReader(podsCSVHeader), 1, 1.0, 0.4)
	if err != nil {
		t.Fatalf("Build returned error: %v", err)
	}
	eventsSeed2, _, err := Build(strings.NewReader(nodesCSV.String()), strings.NewReader(podsCSVHeader), 2, 1.0, 0.4)
	if err != nil {
		t.Fatalf("Build returned error: %v", err)
	}

	namesSeed1 := nodeCreateNames(eventsSeed1)
	namesSeed2 := nodeCreateNames(eventsSeed2)
	if slices.Equal(namesSeed1, namesSeed2) {
		t.Errorf("different seeds (1, 2) produced the same node selection: %v", namesSeed1)
	}
}

func TestBuild_UsesAllNodes(t *testing.T) {
	nodesCSV := strings.NewReader(nodesCSVHeader +
		"openb-node-0000,32000,262144,1,\n" +
		"openb-node-0001,32000,262144,1,\n")
	podsCSV := strings.NewReader(podsCSVHeader +
		"openb-pod-0000,1000,1024,0,0,,LS,Running,0,100,10\n" +
		"openb-pod-0001,1000,1024,0,0,,LS,Running,50,150,60\n")

	events, summary, err := Build(nodesCSV, podsCSV, 1, 0.0001, 1.0)
	if err != nil {
		t.Fatalf("Build returned error: %v", err)
	}

	nodeCreates := countEventsByType(events, definition.EventTypeCreate, isNodeObject)
	if nodeCreates != 2 {
		t.Errorf("node create events = %d, want 2", nodeCreates)
	}
	if summary.UsedPodCount != 2 {
		t.Errorf("UsedPodCount = %d, want 2", summary.UsedPodCount)
	}
}

func TestBuild_ExcludesPendingPods(t *testing.T) {
	nodesCSV := strings.NewReader(nodesCSVHeader + "openb-node-0000,32000,262144,1,\n")
	podsCSV := strings.NewReader(podsCSVHeader +
		"openb-pod-pending,1000,1024,0,0,,LS,Pending,0,100,10\n" +
		"openb-pod-running,1000,1024,0,0,,LS,Running,0,100,10\n" +
		"openb-pod-running2,1000,1024,0,0,,LS,Running,50,150,60\n")

	events, summary, err := Build(nodesCSV, podsCSV, 1, 0.0001, 1.0)
	if err != nil {
		t.Fatalf("Build returned error: %v", err)
	}

	names := jobCreateNames(events)
	if slices.Contains(names, "openb-pod-pending") {
		t.Errorf("job create names = %v, want it to not contain openb-pod-pending", names)
	}
	if summary.UsedPodCount != 2 {
		t.Errorf("UsedPodCount = %d, want 2", summary.UsedPodCount)
	}
	if summary.ExcludedPendingPodCount != 1 {
		t.Errorf("ExcludedPendingPodCount = %d, want 1", summary.ExcludedPendingPodCount)
	}
}

func TestBuild_KeepsFailedPods(t *testing.T) {
	nodesCSV := strings.NewReader(nodesCSVHeader + "openb-node-0000,32000,262144,1,\n")
	podsCSV := strings.NewReader(podsCSVHeader +
		"openb-pod-failed,1000,1024,0,0,,LS,Failed,0,100,10\n" +
		"openb-pod-running,1000,1024,0,0,,LS,Running,0,100,10\n" +
		"openb-pod-running2,1000,1024,0,0,,LS,Running,50,150,60\n")

	events, summary, err := Build(nodesCSV, podsCSV, 1, 0.0001, 1.0)
	if err != nil {
		t.Fatalf("Build returned error: %v", err)
	}

	names := jobCreateNames(events)
	if len(names) != 3 {
		t.Errorf("job create names = %v, want 3 names (failed pod kept)", names)
	}
	if summary.UsedPodCount != 3 {
		t.Errorf("UsedPodCount = %d, want 3", summary.UsedPodCount)
	}
	if summary.FailedPodCount != 1 {
		t.Errorf("FailedPodCount = %d, want 1", summary.FailedPodCount)
	}
}

func TestBuild_ExecutionDurationIsDeletionMinusScheduled(t *testing.T) {
	nodesCSV := strings.NewReader(nodesCSVHeader + "openb-node-0000,32000,262144,1,\n")
	podsCSV := strings.NewReader(podsCSVHeader +
		"openb-pod-0000,1000,1024,0,0,,LS,Running,0,100,10\n" +
		"openb-pod-0001,1000,1024,0,0,,LS,Running,50,150,60\n")

	events, _, err := Build(nodesCSV, podsCSV, 1, 0.0001, 1.0)
	if err != nil {
		t.Fatalf("Build returned error: %v", err)
	}

	job := jobCreateByName(events, "openb-pod-0000")
	if job == nil {
		t.Fatalf("no create event for openb-pod-0000")
	}
	key := definition.ExecutionDurationAnnotationKey(consts.UserID)
	got := job.Spec.Template.Annotations[key]
	want := (90 * time.Second).String()
	if got != want {
		t.Errorf("execution duration annotation = %q, want %q", got, want)
	}
}

func TestBuild_NodeModelIsAlsoWrittenUnderModelKey(t *testing.T) {
	nodesCSV := strings.NewReader(nodesCSVHeader + "openb-node-0000,32000,262144,1,V100M16\n")
	podsCSV := strings.NewReader(podsCSVHeader + "openb-pod-0000,1000,1024,1,1000,,LS,Running,0,100,10\n" +
		"openb-pod-0001,1000,1024,0,0,,LS,Running,50,150,60\n")

	events, _, err := Build(nodesCSV, podsCSV, 1, 0.0001, 1.0)
	if err != nil {
		t.Fatalf("Build returned error: %v", err)
	}

	node := nodeCreateByName(events, "openb-node-0000")
	if node == nil {
		t.Fatalf("no create event for openb-node-0000")
	}
	if got := node.Labels[alibaba.ModelKey]; got != "V100M16" {
		t.Errorf("node label %s = %q, want %q", alibaba.ModelKey, got, "V100M16")
	}
}

func TestBuild_NodeWithoutModelHasNoModelKey(t *testing.T) {
	nodesCSV := strings.NewReader(nodesCSVHeader + "openb-node-0000,32000,262144,1,\n")
	podsCSV := strings.NewReader(podsCSVHeader + "openb-pod-0000,1000,1024,1,1000,,LS,Running,0,100,10\n" +
		"openb-pod-0001,1000,1024,0,0,,LS,Running,50,150,60\n")

	events, _, err := Build(nodesCSV, podsCSV, 1, 0.0001, 1.0)
	if err != nil {
		t.Fatalf("Build returned error: %v", err)
	}

	node := nodeCreateByName(events, "openb-node-0000")
	if node == nil {
		t.Fatalf("no create event for openb-node-0000")
	}
	if got, ok := node.Labels[alibaba.ModelKey]; ok {
		t.Errorf("node label %s = %q, want none", alibaba.ModelKey, got)
	}
}

func TestBuild_PodModelIsWrittenUnderModelKeyAsListed(t *testing.T) {
	nodesCSV := strings.NewReader(nodesCSVHeader + "openb-node-0000,32000,262144,1,V100M16\n")
	podsCSV := strings.NewReader(podsCSVHeader + "openb-pod-0000,1000,1024,1,1000,V100M16|V100M32,LS,Running,0,100,10\n" +
		"openb-pod-0001,1000,1024,0,0,,LS,Running,50,150,60\n")

	events, _, err := Build(nodesCSV, podsCSV, 1, 0.0001, 1.0)
	if err != nil {
		t.Fatalf("Build returned error: %v", err)
	}

	job := jobCreateByName(events, "openb-pod-0000")
	if job == nil {
		t.Fatalf("no create event for openb-pod-0000")
	}
	if got := job.Spec.Template.Annotations[alibaba.ModelKey]; got != "V100M16|V100M32" {
		t.Errorf("pod annotation %s = %q, want %q", alibaba.ModelKey, got, "V100M16|V100M32")
	}
}

func TestBuild_PodWithoutModelHasNoModelKey(t *testing.T) {
	nodesCSV := strings.NewReader(nodesCSVHeader + "openb-node-0000,32000,262144,1,V100M16\n")
	podsCSV := strings.NewReader(podsCSVHeader + "openb-pod-0000,1000,1024,1,1000,,LS,Running,0,100,10\n" +
		"openb-pod-0001,1000,1024,0,0,,LS,Running,50,150,60\n")

	events, _, err := Build(nodesCSV, podsCSV, 1, 0.0001, 1.0)
	if err != nil {
		t.Fatalf("Build returned error: %v", err)
	}

	job := jobCreateByName(events, "openb-pod-0000")
	if job == nil {
		t.Fatalf("no create event for openb-pod-0000")
	}
	if got, ok := job.Spec.Template.Annotations[alibaba.ModelKey]; ok {
		t.Errorf("pod annotation %s = %q, want none", alibaba.ModelKey, got)
	}
}

func TestBuild_PodGPUAnnotationsMatchCSV(t *testing.T) {
	nodesCSV := strings.NewReader(nodesCSVHeader + "openb-node-0000,32000,262144,2,V100M16\n")
	podsCSV := strings.NewReader(podsCSVHeader +
		"openb-pod-0000,1000,1024,2,500,,LS,Running,0,100,10\n" +
		"openb-pod-0001,1000,1024,0,0,,LS,Running,50,150,60\n")

	events, _, err := Build(nodesCSV, podsCSV, 1, 0.0001, 1.0)
	if err != nil {
		t.Fatalf("Build returned error: %v", err)
	}

	job := jobCreateByName(events, "openb-pod-0000")
	if job == nil {
		t.Fatalf("no create event for openb-pod-0000")
	}
	annotations := job.Spec.Template.Annotations
	if got := annotations[alibaba.CountKey]; got != "2" {
		t.Errorf("gpu-count annotation = %q, want %q", got, "2")
	}
	if got := annotations[alibaba.MilliKey]; got != "500" {
		t.Errorf("gpu-milli annotation = %q, want %q", got, "500")
	}
}

func TestBuild_PodHasNoGPUExtendedResourceRequest(t *testing.T) {
	nodesCSV := strings.NewReader(nodesCSVHeader + "openb-node-0000,32000,262144,2,V100M16\n")
	podsCSV := strings.NewReader(podsCSVHeader +
		"openb-pod-0000,1000,1024,2,500,,LS,Running,0,100,10\n" +
		"openb-pod-anchor,1000,1024,0,0,,LS,Running,50,150,60\n")

	events, _, err := Build(nodesCSV, podsCSV, 1, 0.0001, 1.0)
	if err != nil {
		t.Fatalf("Build returned error: %v", err)
	}

	job := jobCreateByName(events, "openb-pod-0000")
	if job == nil {
		t.Fatalf("no create event for openb-pod-0000")
	}
	requests := job.Spec.Template.Spec.Containers[0].Resources.Requests
	if _, ok := requests[corev1.ResourceName("nvidia.com/gpu")]; ok {
		t.Errorf("requests = %v, want no nvidia.com/gpu extended resource", requests)
	}
}

func TestBuild_CPUOnlyPodHasNoGPUAnnotation(t *testing.T) {
	nodesCSV := strings.NewReader(nodesCSVHeader + "openb-node-0000,32000,262144,2,V100M16\n")
	podsCSV := strings.NewReader(podsCSVHeader +
		"openb-pod-cpu-only,1000,1024,0,0,,LS,Running,0,100,10\n" +
		"openb-pod-anchor,1000,1024,0,0,,LS,Running,50,150,60\n")

	events, _, err := Build(nodesCSV, podsCSV, 1, 0.0001, 1.0)
	if err != nil {
		t.Fatalf("Build returned error: %v", err)
	}

	job := jobCreateByName(events, "openb-pod-cpu-only")
	if job == nil {
		t.Fatalf("no create event for openb-pod-cpu-only")
	}
	annotations := job.Spec.Template.Annotations
	if _, ok := annotations[alibaba.MilliKey]; ok {
		t.Errorf("annotations = %v, want no alibabacloud.com/gpu-milli for a CPU-only pod", annotations)
	}
	if _, ok := annotations[alibaba.CountKey]; ok {
		t.Errorf("annotations = %v, want no alibabacloud.com/gpu-count for a CPU-only pod", annotations)
	}
}

func TestBuild_NodeGPUCountIsOnTheNodesAnnotationOnly(t *testing.T) {
	nodesCSV := strings.NewReader(nodesCSVHeader + "openb-node-0000,32000,262144,4,V100M16\n")
	podsCSV := strings.NewReader(podsCSVHeader)

	events, _, err := Build(nodesCSV, podsCSV, 1, 1.0, 1.0)
	if err != nil {
		t.Fatalf("Build returned error: %v", err)
	}

	node := nodeCreateByName(events, "openb-node-0000")
	if node == nil {
		t.Fatalf("no create event for openb-node-0000")
	}
	if got := node.Annotations[alibaba.CountKey]; got != "4" {
		t.Errorf("gpu-count annotation = %q, want %q", got, "4")
	}
	for _, name := range []string{alibaba.CountKey, "alibabacloud.com/gpu-milli", "nvidia.com/gpu"} {
		if _, ok := node.Status.Capacity[corev1.ResourceName(name)]; ok {
			t.Errorf("capacity = %v, want no %s", node.Status.Capacity, name)
		}
		if _, ok := node.Status.Allocatable[corev1.ResourceName(name)]; ok {
			t.Errorf("allocatable = %v, want no %s", node.Status.Allocatable, name)
		}
	}
}

func TestBuild_AddsNodeAffinityFromGPUSpec(t *testing.T) {
	nodesCSV := strings.NewReader(nodesCSVHeader + "openb-node-0000,32000,262144,1,V100M16\n")
	podsCSV := strings.NewReader(podsCSVHeader +
		"openb-pod-0000,1000,1024,1,1000,V100M16|V100M32,LS,Running,0,100,10\n" +
		"openb-pod-0001,1000,1024,0,0,,LS,Running,50,150,60\n")

	events, _, err := Build(nodesCSV, podsCSV, 1, 0.0001, 1.0)
	if err != nil {
		t.Fatalf("Build returned error: %v", err)
	}

	job := jobCreateByName(events, "openb-pod-0000")
	if job == nil {
		t.Fatalf("no create event for openb-pod-0000")
	}
	affinity := job.Spec.Template.Spec.Affinity
	if affinity == nil || affinity.NodeAffinity == nil ||
		affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution == nil {
		t.Fatalf("no nodeAffinity set, got %+v", affinity)
	}
	terms := affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution.NodeSelectorTerms
	if len(terms) != 1 || len(terms[0].MatchExpressions) != 1 {
		t.Fatalf("unexpected nodeSelectorTerms: %+v", terms)
	}
	expr := terms[0].MatchExpressions[0]
	wantKey := fmt.Sprintf("%s/model", consts.UserID)
	if expr.Key != wantKey {
		t.Errorf("matchExpression key = %q, want %q", expr.Key, wantKey)
	}
	if expr.Operator != corev1.NodeSelectorOpIn {
		t.Errorf("matchExpression operator = %q, want In", expr.Operator)
	}
	wantValues := []string{"V100M16", "V100M32"}
	if !slices.Equal(expr.Values, wantValues) {
		t.Errorf("matchExpression values = %v, want %v", expr.Values, wantValues)
	}
}

func TestBuild_NoNodeAffinityWithoutGPUSpec(t *testing.T) {
	nodesCSV := strings.NewReader(nodesCSVHeader + "openb-node-0000,32000,262144,1,\n")
	podsCSV := strings.NewReader(podsCSVHeader +
		"openb-pod-0000,1000,1024,0,0,,LS,Running,0,100,10\n" +
		"openb-pod-0001,1000,1024,0,0,,LS,Running,50,150,60\n")

	events, _, err := Build(nodesCSV, podsCSV, 1, 0.0001, 1.0)
	if err != nil {
		t.Fatalf("Build returned error: %v", err)
	}

	job := jobCreateByName(events, "openb-pod-0000")
	if job == nil {
		t.Fatalf("no create event for openb-pod-0000")
	}
	if job.Spec.Template.Spec.Affinity != nil {
		t.Errorf("affinity = %+v, want nil", job.Spec.Template.Spec.Affinity)
	}
}

func tenEligiblePodsCSV() *strings.Reader {
	var b strings.Builder
	b.WriteString(podsCSVHeader)
	for i := 0; i < 10; i++ {
		fmt.Fprintf(&b, "openb-pod-%04d,1000,1024,0,0,,LS,Running,%d,%d,%d\n", i, i*10, i*10+100, i*10+10)
	}
	return strings.NewReader(b.String())
}

func sixPodsAtTheSameCreationTimeCSV() *strings.Reader {
	var b strings.Builder
	b.WriteString(podsCSVHeader)
	for i := 0; i < 6; i++ {
		fmt.Fprintf(&b, "openb-pod-%04d,1000,1024,0,0,,LS,Running,0,100,10\n", i)
	}
	b.WriteString("openb-pod-anchor,1000,1024,0,0,,LS,Running,1000000,1000100,1000010\n")
	return strings.NewReader(b.String())
}

func TestBuild_SameSeedProducesSameOrder(t *testing.T) {
	nodesCSV1 := strings.NewReader(nodesCSVHeader + "openb-node-0000,32000,262144,1,\n")
	nodesCSV2 := strings.NewReader(nodesCSVHeader + "openb-node-0000,32000,262144,1,\n")

	events1, _, err := Build(nodesCSV1, tenEligiblePodsCSV(), 42, 0.0001, 1.0)
	if err != nil {
		t.Fatalf("Build returned error: %v", err)
	}
	events2, _, err := Build(nodesCSV2, tenEligiblePodsCSV(), 42, 0.0001, 1.0)
	if err != nil {
		t.Fatalf("Build returned error: %v", err)
	}

	names1 := jobCreateNames(events1)
	names2 := jobCreateNames(events2)
	if !slices.Equal(names1, names2) {
		t.Errorf("same seed produced different orders: %v vs %v", names1, names2)
	}
}

func TestBuild_ShufflesOrderOfSameCreationTime(t *testing.T) {
	nodesCSV1 := strings.NewReader(nodesCSVHeader + "openb-node-0000,32000,262144,1,\n")
	nodesCSV2 := strings.NewReader(nodesCSVHeader + "openb-node-0000,32000,262144,1,\n")
	nodesCSV3 := strings.NewReader(nodesCSVHeader + "openb-node-0000,32000,262144,1,\n")

	eventsSeed1a, _, err := Build(nodesCSV1, sixPodsAtTheSameCreationTimeCSV(), 1, 0.0001, 1.0)
	if err != nil {
		t.Fatalf("Build returned error: %v", err)
	}
	eventsSeed1b, _, err := Build(nodesCSV3, sixPodsAtTheSameCreationTimeCSV(), 1, 0.0001, 1.0)
	if err != nil {
		t.Fatalf("Build returned error: %v", err)
	}
	eventsSeed2, _, err := Build(nodesCSV2, sixPodsAtTheSameCreationTimeCSV(), 2, 0.0001, 1.0)
	if err != nil {
		t.Fatalf("Build returned error: %v", err)
	}

	namesSeed1a := jobCreateNames(eventsSeed1a)
	namesSeed1b := jobCreateNames(eventsSeed1b)
	namesSeed2 := jobCreateNames(eventsSeed2)

	if !slices.Equal(namesSeed1a, namesSeed1b) {
		t.Errorf("same seed produced different orders: %v vs %v", namesSeed1a, namesSeed1b)
	}
	if slices.Equal(namesSeed1a, namesSeed2) {
		t.Errorf("different seeds (1, 2) produced the same order: %v", namesSeed1a)
	}
}

func TestBuild_SubmissionIntervalIsCreationTimeGap(t *testing.T) {
	nodesCSV := strings.NewReader(nodesCSVHeader + "openb-node-0000,32000,262144,1,\n")
	podsCSV := strings.NewReader(podsCSVHeader +
		"openb-pod-0000,1000,1024,0,0,,LS,Running,0,10,0\n" +
		"openb-pod-0001,1000,1024,0,0,,LS,Running,30,40,30\n" +
		"openb-pod-0002,1000,1024,0,0,,LS,Running,100,110,100\n")

	events, _, err := Build(nodesCSV, podsCSV, 1, 0.00625, 1.0)
	if err != nil {
		t.Fatalf("Build returned error: %v", err)
	}

	var intervals []time.Duration
	for _, e := range events {
		if _, ok := e.Object().(*appsv1.ReplicaSet); ok && e.EventType() == definition.EventTypeCreate {
			intervals = append(intervals, e.Interval())
		}
	}
	if len(intervals) != 3 {
		t.Fatalf("got %d pod create events, want 3", len(intervals))
	}
	if intervals[0] != 0 {
		t.Errorf("intervals[0] = %v, want 0 (first pod has no preceding gap)", intervals[0])
	}
	if intervals[1] != 30*time.Second {
		t.Errorf("intervals[1] = %v, want 30s", intervals[1])
	}
	if intervals[2] != 70*time.Second {
		t.Errorf("intervals[2] = %v, want 70s", intervals[2])
	}
}

func TestBuild_DemandIsClampedToOverlapWithSubmissionPeriod(t *testing.T) {
	nodesCSV := strings.NewReader(nodesCSVHeader + "openb-node-0000,1000,0,1,\n")
	podsCSV := strings.NewReader(podsCSVHeader +
		"openb-pod-0000,1000,0,0,0,,LS,Running,0,1000,0\n" +
		"openb-pod-0001,1000,0,0,0,,LS,Running,100,101,100\n")

	_, summary, err := Build(nodesCSV, podsCSV, 1, 1.0, 1.0)
	if err != nil {
		t.Fatalf("Build returned error: %v", err)
	}

	if !approxEqual(summary.RhoBeforeScaling.CPUMilli, 1.0, 1e-9) {
		t.Errorf("RhoBeforeScaling.CPUMilli = %v, want 1.0 (not 10.0, which is what an unclamped duration would give)", summary.RhoBeforeScaling.CPUMilli)
	}
}

func TestBuild_RhoIsDrivenByGPUWhenItIsTheBottleneck(t *testing.T) {
	nodesCSV := strings.NewReader(nodesCSVHeader + "openb-node-0000,32000,262144,2,\n")
	podsCSV := strings.NewReader(podsCSVHeader +
		"openb-pod-0000,1,1,2,1000,,LS,Running,0,10,0\n" +
		"openb-pod-0001,1,1,2,1000,,LS,Running,50,60,50\n" +
		"openb-pod-anchor,1,1,0,0,,LS,Running,100,100,100\n")

	_, summary, err := Build(nodesCSV, podsCSV, 1, 0.4, 1.0)
	if err != nil {
		t.Fatalf("Build returned error: %v", err)
	}
	if !approxEqual(summary.RhoBeforeScaling.GPU, 0.2, 1e-9) {
		t.Errorf("RhoBeforeScaling.GPU = %v, want 0.2", summary.RhoBeforeScaling.GPU)
	}
	if !approxEqual(summary.RhoAfterScaling.GPU, 0.4, 1e-6) {
		t.Errorf("RhoAfterScaling.GPU = %v, want 0.4 (the target)", summary.RhoAfterScaling.GPU)
	}
	if !approxEqual(summary.Multiplier, 0.5, 1e-6) {
		t.Errorf("Multiplier = %v, want 0.5", summary.Multiplier)
	}
}

func TestBuild_RhoBeforeAndAfterScaling(t *testing.T) {
	nodesCSV := strings.NewReader(nodesCSVHeader + "openb-node-0000,10000,0,1,\n")
	podsCSV := strings.NewReader(podsCSVHeader +
		"openb-pod-0000,1000,0,0,0,,LS,Running,0,10,0\n" +
		"openb-pod-0001,1000,0,0,0,,LS,Running,50,60,50\n" +
		"openb-pod-anchor,1000,0,0,0,,LS,Running,100,100,100\n")

	_, summary, err := Build(nodesCSV, podsCSV, 1, 0.05, 1.0)
	if err != nil {
		t.Fatalf("Build returned error: %v", err)
	}

	if !approxEqual(summary.RhoBeforeScaling.CPUMilli, 0.02, 1e-9) {
		t.Errorf("RhoBeforeScaling.CPUMilli = %v, want 0.02", summary.RhoBeforeScaling.CPUMilli)
	}
	if !approxEqual(summary.RhoAfterScaling.CPUMilli, 0.05, 1e-6) {
		t.Errorf("RhoAfterScaling.CPUMilli = %v, want 0.05 (the target)", summary.RhoAfterScaling.CPUMilli)
	}
	if !approxEqual(summary.Multiplier, 0.4, 1e-6) {
		t.Errorf("Multiplier = %v, want 0.4", summary.Multiplier)
	}
	if diff := summary.SubmissionPeriod - 40*time.Second; diff > time.Millisecond || diff < -time.Millisecond {
		t.Errorf("SubmissionPeriod = %v, want ~40s (period 100s scaled by the multiplier 0.4)", summary.SubmissionPeriod)
	}
}

func TestBuild_RhoUsesCapacitySummedAcrossNodes(t *testing.T) {
	nodesCSV := strings.NewReader(nodesCSVHeader +
		"openb-node-0000,5000,0,1,\n" +
		"openb-node-0001,5000,0,1,\n")
	podsCSV := strings.NewReader(podsCSVHeader +
		"openb-pod-0000,1000,0,0,0,,LS,Running,0,10,0\n" +
		"openb-pod-0001,1000,0,0,0,,LS,Running,50,60,50\n" +
		"openb-pod-anchor,1000,0,0,0,,LS,Running,100,100,100\n")

	_, summary, err := Build(nodesCSV, podsCSV, 1, 0.05, 1.0)
	if err != nil {
		t.Fatalf("Build returned error: %v", err)
	}
	if !approxEqual(summary.RhoBeforeScaling.CPUMilli, 0.02, 1e-9) {
		t.Errorf("RhoBeforeScaling.CPUMilli = %v, want 0.02", summary.RhoBeforeScaling.CPUMilli)
	}
}

func TestBuild_RhoBeforeAndAfterScaling_Memory(t *testing.T) {
	nodesCSV := strings.NewReader(nodesCSVHeader + "openb-node-0000,1000000,10000,1,\n")
	podsCSV := strings.NewReader(podsCSVHeader +
		"openb-pod-0000,1,1000,0,0,,LS,Running,0,10,0\n" +
		"openb-pod-0001,1,1000,0,0,,LS,Running,50,60,50\n" +
		"openb-pod-anchor,1,1000,0,0,,LS,Running,100,100,100\n")

	_, summary, err := Build(nodesCSV, podsCSV, 1, 0.05, 1.0)
	if err != nil {
		t.Fatalf("Build returned error: %v", err)
	}

	if !approxEqual(summary.RhoBeforeScaling.MemoryMiB, 0.02, 1e-9) {
		t.Errorf("RhoBeforeScaling.MemoryMiB = %v, want 0.02", summary.RhoBeforeScaling.MemoryMiB)
	}
	if !approxEqual(summary.RhoAfterScaling.MemoryMiB, 0.05, 1e-6) {
		t.Errorf("RhoAfterScaling.MemoryMiB = %v, want 0.05 (the target)", summary.RhoAfterScaling.MemoryMiB)
	}
}

func TestBuild_MultiplierCanExceedOneWhenTargetIsBelowCurrentRho(t *testing.T) {
	nodesCSV := strings.NewReader(nodesCSVHeader + "openb-node-0000,10000,0,1,\n")
	podsCSV := strings.NewReader(podsCSVHeader +
		"openb-pod-0000,1000,0,0,0,,LS,Running,0,10,0\n" +
		"openb-pod-0001,1000,0,0,0,,LS,Running,50,60,50\n" +
		"openb-pod-anchor,1000,0,0,0,,LS,Running,100,100,100\n")

	_, summary, err := Build(nodesCSV, podsCSV, 1, 0.01, 1.0)
	if err != nil {
		t.Fatalf("Build returned error: %v", err)
	}

	if !approxEqual(summary.Multiplier, 2.0, 1e-6) {
		t.Errorf("Multiplier = %v, want 2.0 (greater than 1)", summary.Multiplier)
	}
	if !approxEqual(summary.RhoAfterScaling.CPUMilli, 0.01, 1e-6) {
		t.Errorf("RhoAfterScaling.CPUMilli = %v, want 0.01 (the target)", summary.RhoAfterScaling.CPUMilli)
	}
}

func TestBuild_ErrorsWhenMultiplierWouldExceedSearchLimit(t *testing.T) {
	nodesCSV := strings.NewReader(nodesCSVHeader + "openb-node-0000,10000,0,1,\n")
	podsCSV := strings.NewReader(podsCSVHeader +
		"openb-pod-0000,1000,0,0,0,,LS,Running,0,10,0\n" +
		"openb-pod-0001,1000,0,0,0,,LS,Running,50,60,50\n" +
		"openb-pod-anchor,1000,0,0,0,,LS,Running,100,100,100\n")

	_, _, err := Build(nodesCSV, podsCSV, 1, 1e-20, 1.0)
	if err == nil {
		t.Fatal("Build returned no error for a target rho requiring a multiplier beyond the search limit")
	}
	if !strings.Contains(err.Error(), "could not find a multiplier") {
		t.Errorf("error = %q, want it to say a multiplier could not be found", err)
	}
}

func TestBuild_ErrorsOnUnreachableTargetRho(t *testing.T) {
	nodesCSV := strings.NewReader(nodesCSVHeader + "openb-node-0000,10000,0,1,\n")
	podsCSV := strings.NewReader(podsCSVHeader +
		"openb-pod-0000,1000,0,0,0,,LS,Running,0,10,0\n" +
		"openb-pod-0001,1000,0,0,0,,LS,Running,50,60,50\n" +
		"openb-pod-anchor,1000,0,0,0,,LS,Running,100,100,100\n")

	_, _, err := Build(nodesCSV, podsCSV, 1, 1.0, 1.0)
	if err == nil {
		t.Fatal("Build returned no error for an unreachable target rho")
	}
	if !strings.Contains(err.Error(), "unreachable") {
		t.Errorf("error = %q, want it to say the target rho is unreachable", err)
	}
}

func TestBuild_AllPodsPendingUsesNoPods(t *testing.T) {
	nodesCSV := strings.NewReader(nodesCSVHeader + "openb-node-0000,32000,262144,1,\n")
	podsCSV := strings.NewReader(podsCSVHeader +
		"openb-pod-0000,1000,1024,0,0,,LS,Pending,0,100,\n" +
		"openb-pod-0001,1000,1024,0,0,,LS,Pending,50,150,\n")

	events, summary, err := Build(nodesCSV, podsCSV, 1, 1.0, 1.0)
	if err != nil {
		t.Fatalf("Build returned error: %v", err)
	}

	if summary.UsedPodCount != 0 {
		t.Errorf("UsedPodCount = %d, want 0", summary.UsedPodCount)
	}
	if len(jobCreateNames(events)) != 0 {
		t.Errorf("job create events = %v, want none", jobCreateNames(events))
	}
	if summary.RhoBeforeScaling.Max() != 0 {
		t.Errorf("RhoBeforeScaling = %+v, want all 0", summary.RhoBeforeScaling)
	}
	if summary.RhoAfterScaling.Max() != 0 {
		t.Errorf("RhoAfterScaling = %+v, want all 0", summary.RhoAfterScaling)
	}
}

func TestBuild_ErrorsOnZeroSubmissionPeriod(t *testing.T) {
	nodesCSV := strings.NewReader(nodesCSVHeader + "openb-node-0000,32000,262144,1,\n")
	podsCSV := strings.NewReader(podsCSVHeader +
		"openb-pod-0000,1000,1024,0,0,,LS,Running,0,100,10\n" +
		"openb-pod-0001,1000,1024,0,0,,LS,Running,0,100,10\n")

	_, _, err := Build(nodesCSV, podsCSV, 1, 1.0, 1.0)
	if err == nil {
		t.Fatal("Build returned no error for a zero submission period")
	}
}

func TestBuild_ErrorsWhenNoGPUNodeRemains(t *testing.T) {
	nodesCSV := strings.NewReader(nodesCSVHeader +
		"openb-node-0000,32000,262144,0,\n" +
		"openb-node-0001,32000,262144,0,\n")
	podsCSV := strings.NewReader(podsCSVHeader +
		"openb-pod-0000,1000,1024,0,0,,LS,Running,0,100,10\n" +
		"openb-pod-0001,1000,1024,0,0,,LS,Running,50,150,60\n")

	_, _, err := Build(nodesCSV, podsCSV, 1, 1.0, 1.0)
	if err == nil {
		t.Fatal("Build returned no error when no GPU node remains")
	}
}

func TestBuild_ErrorsOnZeroDemand(t *testing.T) {
	nodesCSV := strings.NewReader(nodesCSVHeader + "openb-node-0000,32000,262144,1,\n")
	podsCSV := strings.NewReader(podsCSVHeader +
		"openb-pod-0000,1000,1024,0,0,,LS,Running,0,10,10\n" +
		"openb-pod-0001,1000,1024,0,0,,LS,Running,50,60,60\n")

	_, _, err := Build(nodesCSV, podsCSV, 1, 1.0, 1.0)
	if err == nil {
		t.Fatal("Build returned no error for a zero total demand")
	}
}

func TestBuild_ErrorsOnPodExceedingEveryNodeCapacity(t *testing.T) {
	nodesCSV := strings.NewReader(nodesCSVHeader + "openb-node-0000,1000,1024,1,\n")
	podsCSV := strings.NewReader(podsCSVHeader + "openb-pod-0000,2000,1024,0,0,,LS,Running,0,100,10\n")

	_, _, err := Build(nodesCSV, podsCSV, 1, 1.0, 1.0)
	if err == nil {
		t.Fatal("Build returned no error for a pod exceeding every node's cpu capacity")
	}
	if !strings.Contains(err.Error(), "openb-pod-0000") {
		t.Errorf("error = %q, want it to name the pod", err)
	}
}

func TestBuild_ErrorsOnPodExceedingEveryNodeMemory(t *testing.T) {
	nodesCSV := strings.NewReader(nodesCSVHeader + "openb-node-0000,2000,1024,1,\n")
	podsCSV := strings.NewReader(podsCSVHeader + "openb-pod-0000,1000,2048,0,0,,LS,Running,0,100,10\n")

	_, _, err := Build(nodesCSV, podsCSV, 1, 1.0, 1.0)
	if err == nil {
		t.Fatal("Build returned no error for a pod exceeding every node's memory capacity")
	}
	if !strings.Contains(err.Error(), "openb-pod-0000") {
		t.Errorf("error = %q, want it to name the pod", err)
	}
}

func TestBuild_ErrorsOnPodExceedingEveryNodeGPUCount(t *testing.T) {
	nodesCSV := strings.NewReader(nodesCSVHeader + "openb-node-0000,32000,262144,1,V100M16\n")
	podsCSV := strings.NewReader(podsCSVHeader + "openb-pod-0000,1000,1024,2,1000,,LS,Running,0,100,10\n")

	_, _, err := Build(nodesCSV, podsCSV, 1, 1.0, 1.0)
	if err == nil {
		t.Fatal("Build returned no error for a pod exceeding every node's gpu count")
	}
}

func TestBuild_ErrorsOnNodeShrinkRatioOutOfRange(t *testing.T) {
	for _, ratio := range []float64{-0.5, 1.5} {
		nodesCSV := strings.NewReader(nodesCSVHeader + "openb-node-0000,32000,262144,1,\n")
		podsCSV := strings.NewReader(podsCSVHeader +
			"openb-pod-0000,1000,1024,0,0,,LS,Running,0,100,10\n")

		_, _, err := Build(nodesCSV, podsCSV, 1, 1.0, ratio)
		if err == nil {
			t.Errorf("ratio=%v: Build returned no error", ratio)
		}
	}
}

func TestBuild_ErrorsOnNonPositiveTargetRho(t *testing.T) {
	for _, targetRho := range []float64{0, -1} {
		nodesCSV := strings.NewReader(nodesCSVHeader + "openb-node-0000,32000,262144,1,\n")
		podsCSV := strings.NewReader(podsCSVHeader +
			"openb-pod-0000,1000,1024,0,0,,LS,Running,0,100,10\n")

		_, _, err := Build(nodesCSV, podsCSV, 1, targetRho, 1.0)
		if err == nil {
			t.Errorf("targetRho=%v: Build returned no error", targetRho)
		}
	}
}

func TestBuild_ErrorsOnNaNNodeShrinkRatio(t *testing.T) {
	nodesCSV := strings.NewReader(nodesCSVHeader + "openb-node-0000,32000,262144,1,\n")
	podsCSV := strings.NewReader(podsCSVHeader +
		"openb-pod-0000,1000,1024,0,0,,LS,Running,0,100,10\n" +
		"openb-pod-0001,1000,1024,0,0,,LS,Running,50,150,60\n")

	_, _, err := Build(nodesCSV, podsCSV, 1, 1.0, math.NaN())
	if err == nil {
		t.Fatal("Build returned no error for a NaN nodeShrinkRatio")
	}
}

func TestBuild_ErrorsOnNaNTargetRho(t *testing.T) {
	nodesCSV := strings.NewReader(nodesCSVHeader + "openb-node-0000,32000,262144,1,\n")
	podsCSV := strings.NewReader(podsCSVHeader +
		"openb-pod-0000,1000,1024,0,0,,LS,Running,0,100,10\n" +
		"openb-pod-0001,1000,1024,0,0,,LS,Running,50,150,60\n")

	_, _, err := Build(nodesCSV, podsCSV, 1, math.NaN(), 1.0)
	if err == nil {
		t.Fatal("Build returned no error for a NaN targetRho")
	}
}

func TestBuild_JobCPUMemoryRequestsMatchCSV(t *testing.T) {
	nodesCSV := strings.NewReader(nodesCSVHeader + "openb-node-0000,32000,262144,3,\n")
	podsCSV := strings.NewReader(podsCSVHeader +
		"openb-pod-0000,1234,5678,3,0,,LS,Running,0,100,10\n" +
		"openb-pod-0001,1000,1024,0,0,,LS,Running,50,150,60\n")

	events, _, err := Build(nodesCSV, podsCSV, 1, 0.0001, 1.0)
	if err != nil {
		t.Fatalf("Build returned error: %v", err)
	}

	job := jobCreateByName(events, "openb-pod-0000")
	if job == nil {
		t.Fatalf("no create event for openb-pod-0000")
	}
	requests := job.Spec.Template.Spec.Containers[0].Resources.Requests
	if got := requests.Cpu().MilliValue(); got != 1234 {
		t.Errorf("cpu request = %dm, want 1234m", got)
	}
	if got := requests.Memory().Value(); got != 5678*1024*1024 {
		t.Errorf("memory request = %d bytes, want %d bytes", got, 5678*1024*1024)
	}
}

func TestBuild_KeepsOnlyNodesWithGPUs(t *testing.T) {
	nodesCSV := strings.NewReader(nodesCSVHeader +
		"openb-node-cpu-only,32000,262144,0,\n" +
		"openb-node-gpu,32000,262144,2,V100M16\n")
	podsCSV := strings.NewReader(podsCSVHeader +
		"openb-pod-0000,1000,1024,0,0,,LS,Running,0,100,10\n" +
		"openb-pod-0001,1000,1024,0,0,,LS,Running,50,150,60\n")

	events, _, err := Build(nodesCSV, podsCSV, 1, 0.01, 1.0)
	if err != nil {
		t.Fatalf("Build returned error: %v", err)
	}

	if got := nodeCreateNames(events); !slices.Equal(got, []string{"openb-node-gpu"}) {
		t.Errorf("created nodes = %v, want only openb-node-gpu", got)
	}
}

func eventsAsJSON(t *testing.T, events []definition.Event) string {
	t.Helper()
	var b strings.Builder
	for _, e := range events {
		obj, err := json.Marshal(e.Object())
		if err != nil {
			t.Fatalf("marshal object: %v", err)
		}
		fmt.Fprintf(&b, "%s %s %s\n", e.EventType(), e.Interval(), obj)
	}
	return b.String()
}

func TestBuild_ProducesTheWholeEventSequenceOfASmallTrace(t *testing.T) {
	nodesCSV := nodesCSVHeader +
		"node-a,32000,262144,2,V100M16\n" +
		"node-b,16000,65536,0,\n"
	podsCSV := podsCSVHeader +
		"pod-share,4000,8192,1,500,V100M16|V100M32,LS,Running,0,1000,0\n" +
		"pod-whole,2000,4096,2,1000,,BE,Running,30,1030,30\n" +
		"pod-cpu,1000,1024,0,0,,LS,Running,60,1060,60\n"

	events, _, err := Build(strings.NewReader(nodesCSV), strings.NewReader(podsCSV), 1, 0.5, 1.0)
	if err != nil {
		t.Fatalf("Build returned error: %v", err)
	}

	if got := eventsAsJSON(t, events); got != wantSmallTraceEvents {
		t.Errorf("events differ.\ngot:\n%s\nwant:\n%s", got, wantSmallTraceEvents)
	}
}

const wantSmallTraceEvents = `Create 1s {"kind":"Node","apiVersion":"v1","metadata":{"name":"node-a","creationTimestamp":null,"labels":{"alibabacloud.com/gpu-card-model":"V100M16","example.com/model":"V100M16"},"annotations":{"alibabacloud.com/gpu-count":"2"}},"spec":{},"status":{"capacity":{"cpu":"32","memory":"256Gi","pods":"110"},"allocatable":{"cpu":"32","memory":"256Gi","pods":"110"},"daemonEndpoints":{"kubeletEndpoint":{"Port":0}},"nodeInfo":{"machineID":"","systemUUID":"","bootID":"","kernelVersion":"","osImage":"","containerRuntimeVersion":"","kubeletVersion":"","kubeProxyVersion":"","operatingSystem":"","architecture":""}}}
Create 0s {"kind":"ReplicaSet","apiVersion":"apps/v1","metadata":{"name":"pod-share","namespace":"default","creationTimestamp":null},"spec":{"replicas":1,"selector":{"matchLabels":{"app":"example-app"}},"template":{"metadata":{"creationTimestamp":null,"labels":{"app":"example-app"},"annotations":{"alibabacloud.com/gpu-card-model":"V100M16|V100M32","alibabacloud.com/gpu-count":"1","alibabacloud.com/gpu-milli":"500","example.com/execution-duration":"16m40s","example.com/gpu-spec":"V100M16|V100M32","example.com/qos":"LS"}},"spec":{"containers":[{"name":"example-job","image":"registry.example.com/example-job:1.0","resources":{"limits":{"cpu":"4","memory":"8Gi"},"requests":{"cpu":"4","memory":"8Gi"}}}],"affinity":{"nodeAffinity":{"requiredDuringSchedulingIgnoredDuringExecution":{"nodeSelectorTerms":[{"matchExpressions":[{"key":"example.com/model","operator":"In","values":["V100M16","V100M32"]}]}]}}},"schedulerName":"default-scheduler"}}},"status":{"replicas":0}}
Create 20m49.999999999s {"kind":"ReplicaSet","apiVersion":"apps/v1","metadata":{"name":"pod-whole","namespace":"default","creationTimestamp":null},"spec":{"replicas":1,"selector":{"matchLabels":{"app":"example-app"}},"template":{"metadata":{"creationTimestamp":null,"labels":{"app":"example-app"},"annotations":{"alibabacloud.com/gpu-count":"2","alibabacloud.com/gpu-milli":"1000","example.com/execution-duration":"16m40s","example.com/gpu-spec":"","example.com/qos":"BE"}},"spec":{"containers":[{"name":"example-job","image":"registry.example.com/example-job:1.0","resources":{"limits":{"cpu":"2","memory":"4Gi"},"requests":{"cpu":"2","memory":"4Gi"}}}],"schedulerName":"default-scheduler"}}},"status":{"replicas":0}}
Create 20m49.999999999s {"kind":"ReplicaSet","apiVersion":"apps/v1","metadata":{"name":"pod-cpu","namespace":"default","creationTimestamp":null},"spec":{"replicas":1,"selector":{"matchLabels":{"app":"example-app"}},"template":{"metadata":{"creationTimestamp":null,"labels":{"app":"example-app"},"annotations":{"example.com/execution-duration":"16m40s","example.com/gpu-spec":"","example.com/qos":"LS"}},"spec":{"containers":[{"name":"example-job","image":"registry.example.com/example-job:1.0","resources":{"limits":{"cpu":"1","memory":"1Gi"},"requests":{"cpu":"1","memory":"1Gi"}}}],"schedulerName":"default-scheduler"}}},"status":{"replicas":0}}
Delete 876000h0m0s {"kind":"Node","apiVersion":"v1","metadata":{"name":"node-a","creationTimestamp":null,"labels":{"alibabacloud.com/gpu-card-model":"V100M16","example.com/model":"V100M16"},"annotations":{"alibabacloud.com/gpu-count":"2"}},"spec":{},"status":{"capacity":{"cpu":"32","memory":"256Gi","pods":"110"},"allocatable":{"cpu":"32","memory":"256Gi","pods":"110"},"daemonEndpoints":{"kubeletEndpoint":{"Port":0}},"nodeInfo":{"machineID":"","systemUUID":"","bootID":"","kernelVersion":"","osImage":"","containerRuntimeVersion":"","kubeletVersion":"","kubeProxyVersion":"","operatingSystem":"","architecture":""}}}
`
