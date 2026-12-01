// Package alibaba is the adapter for the way Alibaba's GPU-sharing scheduler traces
// (and FGD's public implementation) write GPUs: a count on the node, a share and a
// count on the Pod, and the GPUs a bound Pod holds, all as annotations.
package alibaba

import (
	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/adapter"
	"github.com/pfnet/kube-scheduler-evaluator/pkg/definition"
	corev1 "k8s.io/api/core/v1"
)

// The annotation keys. A node carries the number of GPUs it has under CountKey. A Pod
// carries its request (MilliKey, CountKey), and whoever places it writes the GPUs it
// chose to IndexKey, their numbers joined by "-". ModelKey names the GPU model a Pod is
// constrained to (a Pod annotation) and the one a node has (a node label).
const (
	MilliKey = "alibabacloud.com/gpu-milli"
	CountKey = "alibabacloud.com/gpu-count"
	IndexKey = "alibabacloud.com/gpu-index"
	ModelKey = "alibabacloud.com/gpu-card-model"
)

// Kind is what the adapter is for, and so the key of its request detail in a record.
const Kind = "gpu"

// GPUMilli is the capacity of one GPU, in the unit of the share a Pod asks for.
const GPUMilli = 1000

// Adapter is the adapter of the annotations above. Its keys are "gpu#<number>", and its
// request detail is the list of shares, one for each GPU asked for, such as ["500","500"].
type Adapter struct{}

var _ adapter.Adapter = Adapter{}

func (Adapter) Kind() string { return "" }

func (Adapter) OwnedResources() []string { return nil }

func (Adapter) NodeKeys(*corev1.Node) (definition.Resources, error) { return definition.Resources{}, nil }

func (Adapter) RequestDetail(*corev1.Pod) (definition.RequestDetail, error) {
	return definition.RequestDetail{}, nil
}

func (Adapter) Allocation(*corev1.Pod) (definition.Resources, error) { return definition.Resources{}, nil }

func (Adapter) Satisfies(definition.RequestDetail, definition.Resources) error { return nil }

func (Adapter) WriteAllocation(*corev1.Binding, definition.Resources) error { return nil }

func (Adapter) Choose(definition.Resources, definition.RequestDetail) (definition.Resources, bool, error) {
	return definition.Resources{}, false, nil
}
