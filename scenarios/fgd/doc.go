// Package fgd ports FGD (Fragmentation Gradient Descent)'s score plugin and the GPU-sharing
// Filter/Reserve plugins from the public implementation hkust-adsl/kubernetes-scheduler-simulator
// to the evaluator's version of Kubernetes. The public implementation targets a modified
// Kubernetes 1.20.5; this package reproduces its math (verified against pkg/utils/frag.go,
// pkg/simulator/plugin/fgd_score.go and pkg/type/resource.go) for the evaluator's
// kube-scheduler 1.32 scheduler framework. The fragmentation calculation itself is in
// package fragmentation.
package fgd

import "github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/alibaba"

// gpuCapacityMilli is the capacity of one GPU, in the unit of the share a Pod asks for:
// the one the Alibaba adapter counts in.
const gpuCapacityMilli = alibaba.GPUMilli
