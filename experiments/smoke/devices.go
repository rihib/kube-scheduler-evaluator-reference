package main

import (
	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/adapter"
	"github.com/pfnet/kube-scheduler-evaluator/pkg/definition"
	corev1 "k8s.io/api/core/v1"
)

const (
	gpuNodeKey     = "gpu-node"
	gpuRequestKey  = "gpu-request"
	fpgaNodeKey    = "fpga-node"
	fpgaRequestKey = "fpga-request"
)

type deviceAdapter struct{}

func (deviceAdapter) Kind() string             { return "" }
func (deviceAdapter) OwnedResources() []string { return nil }
func (deviceAdapter) NodeKeys(*corev1.Node) (definition.Resources, error) {
	return definition.Resources{}, nil
}
func (deviceAdapter) RequestDetail(*corev1.Pod) (definition.RequestDetail, error) {
	return definition.RequestDetail{}, nil
}
func (deviceAdapter) Allocation(*corev1.Pod) (definition.Resources, error) {
	return definition.Resources{}, nil
}
func (deviceAdapter) Satisfies(definition.RequestDetail, definition.Resources) error { return nil }
func (deviceAdapter) WriteAllocation(*corev1.Binding, definition.Resources) error    { return nil }
func (deviceAdapter) Choose(definition.Resources, definition.RequestDetail) (definition.Resources, bool, error) {
	return definition.Resources{}, false, nil
}

var gpuAdapter, fpgaAdapter adapter.Adapter = deviceAdapter{}, deviceAdapter{}

func deviceEvents() []definition.Event { return nil }
