package main

import (
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/adapter"
	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/consts"
	"github.com/pfnet/kube-scheduler-evaluator/pkg/definition"
	corev1 "k8s.io/api/core/v1"
)

// The annotations of the two device kinds of the devices scenario. They are written in a
// way that is nothing like the Alibaba adapter's: a node says how many devices of a kind
// it has, a Pod says how many devices of a kind it wants (whole ones, never a share),
// and the devices a bound Pod holds are listed by number, joined by ",".
const (
	gpuNodeKey        = "smoke.example.com/gpus"
	gpuRequestKey     = "smoke.example.com/want-gpus"
	gpuAllocationKey  = "smoke.example.com/assigned-gpus"
	fpgaNodeKey       = "smoke.example.com/fpgas"
	fpgaRequestKey    = "smoke.example.com/want-fpgas"
	fpgaAllocationKey = "smoke.example.com/assigned-fpgas"
)

// deviceAdapter is the adapter of one kind of whole devices, one unit of capacity each.
// Its request detail is the number of devices asked for, such as 2.
type deviceAdapter struct {
	kind          string
	nodeKey       string
	requestKey    string
	allocationKey string
}

var (
	gpuAdapter  adapter.Adapter = deviceAdapter{kind: "gpu", nodeKey: gpuNodeKey, requestKey: gpuRequestKey, allocationKey: gpuAllocationKey}
	fpgaAdapter adapter.Adapter = deviceAdapter{kind: "fpga", nodeKey: fpgaNodeKey, requestKey: fpgaRequestKey, allocationKey: fpgaAllocationKey}
)

func (a deviceAdapter) Kind() string { return a.kind }

func (deviceAdapter) OwnedResources() []string { return nil }

func (a deviceAdapter) NodeKeys(n *corev1.Node) (definition.Resources, error) {
	raw, ok := n.Annotations[a.nodeKey]
	if !ok {
		return definition.Resources{}, nil
	}
	count, err := strconv.Atoi(raw)
	if err != nil || count < 0 {
		return definition.Resources{}, fmt.Errorf("smoke: node %s: invalid %s annotation %q", n.Name, a.nodeKey, raw)
	}
	capacity := make(map[string]int64, count)
	for i := range count {
		capacity[adapter.Key(a.kind, i)] = 1
	}
	return definition.NewResources(capacity), nil
}

func (a deviceAdapter) RequestDetail(p *corev1.Pod) (definition.RequestDetail, error) {
	want, err := a.wanted(p)
	if err != nil || want == 0 {
		return definition.RequestDetail{}, err
	}
	return definition.NewRequestDetail(want)
}

// wanted is how many devices p asks for, 0 if it asks for none.
func (a deviceAdapter) wanted(p *corev1.Pod) (int, error) {
	raw, ok := p.Annotations[a.requestKey]
	if !ok {
		return 0, nil
	}
	want, err := strconv.Atoi(raw)
	if err != nil || want < 1 {
		return 0, fmt.Errorf("smoke: pod %s/%s: %s %q must be a number of at least 1", p.Namespace, p.Name, a.requestKey, raw)
	}
	return want, nil
}

func (a deviceAdapter) Allocation(p *corev1.Pod) (definition.Resources, error) {
	raw, ok := p.Annotations[a.allocationKey]
	if !ok || raw == "" {
		if want, err := a.wanted(p); err != nil || want > 0 {
			return definition.Resources{}, fmt.Errorf("smoke: pod %s/%s asks for %ss but %s is missing (%v)", p.Namespace, p.Name, a.kind, a.allocationKey, err)
		}
		return definition.Resources{}, nil
	}
	allocation := map[string]int64{}
	for _, part := range strings.Split(raw, ",") {
		index, err := strconv.Atoi(part)
		if err != nil || index < 0 {
			return definition.Resources{}, fmt.Errorf("smoke: pod %s/%s: invalid device number %q in %s", p.Namespace, p.Name, part, a.allocationKey)
		}
		allocation[adapter.Key(a.kind, index)] = 1
	}
	return definition.NewResources(allocation), nil
}

func (a deviceAdapter) Satisfies(detail definition.RequestDetail, allocation definition.Resources) error {
	var want int
	if !detail.IsZero() {
		if err := detail.Decode(&want); err != nil {
			return err
		}
	}
	if got := len(allocation.Names()); got != want {
		return fmt.Errorf("allocated %d %ss, want %d", got, a.kind, want)
	}
	return nil
}

func (a deviceAdapter) WriteAllocation(b *corev1.Binding, allocation definition.Resources) error {
	var indexes []int
	for _, name := range allocation.Names() {
		kind, index, ok := adapter.ParseKey(name)
		if !ok || kind != a.kind {
			return fmt.Errorf("smoke: %q is not the key of a %s", name, a.kind)
		}
		indexes = append(indexes, index)
	}
	if len(indexes) == 0 {
		return nil
	}
	sort.Ints(indexes)
	parts := make([]string, len(indexes))
	for i, index := range indexes {
		parts[i] = strconv.Itoa(index)
	}
	if b.Annotations == nil {
		b.Annotations = make(map[string]string, 1)
	}
	b.Annotations[a.allocationKey] = strings.Join(parts, ",")
	return nil
}

// Choose takes the lowest-numbered free devices of this kind, as many as detail asks for.
func (a deviceAdapter) Choose(free definition.Resources, detail definition.RequestDetail) (definition.Resources, bool, error) {
	if detail.IsZero() {
		return definition.Resources{}, true, nil
	}
	var want int
	if err := detail.Decode(&want); err != nil {
		return definition.Resources{}, false, err
	}
	var indexes []int
	for _, name := range free.Names() {
		if kind, index, ok := adapter.ParseKey(name); ok && kind == a.kind {
			indexes = append(indexes, index)
		}
	}
	if len(indexes) < want {
		return definition.Resources{}, false, nil
	}
	sort.Ints(indexes)
	chosen := make(map[string]int64, want)
	for _, index := range indexes[:want] {
		chosen[adapter.Key(a.kind, index)] = 1
	}
	return definition.NewResources(chosen), true, nil
}

// devicesTaskDuration is how long each Pod of the devices scenario runs.
const devicesTaskDuration = time.Minute

// deviceEvents is a node with four GPUs and two FPGAs, then three Pods that each ask for
// one GPU and one FPGA at the same time. The node has two FPGAs, so the third Pod waits
// until one of the first two completes.
func deviceEvents() []definition.Event {
	n := node()
	n.Annotations = map[string]string{gpuNodeKey: "4", fpgaNodeKey: "2"}

	events := []definition.Event{definition.NewEvent(definition.EventTypeCreate, n, 0)}
	for _, rsName := range []string{"device-job-0", "device-job-1", "device-job-2"} {
		rs := replicaSet(rsName)
		rs.Spec.Template.Annotations = map[string]string{
			definition.ExecutionDurationAnnotationKey(consts.UserID): devicesTaskDuration.String(),
			gpuRequestKey:  "1",
			fpgaRequestKey: "1",
		}
		events = append(events, definition.NewEvent(definition.EventTypeCreate, rs, 0))
	}
	return events
}
