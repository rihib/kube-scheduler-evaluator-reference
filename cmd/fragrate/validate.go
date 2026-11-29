// This file holds fragrate's confirmation that --record really came from the
// input version the caller's own --nodes/--pods/--seed/--rho/--shrink build:
// the record's header, the GPU nodes it registers, and each task's own CPU
// request. It is kept apart from series.go (round3 review, maintainability
// Must) because the two change for different reasons — the rules for
// confirming an input version, and the way the series itself is replayed —
// and series.go had grown past this project's file-length basis holding both.

package main

import (
	"fmt"
	"sort"
	"strconv"

	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/fgd"
	"github.com/pfnet/kube-scheduler-evaluator/pkg/definition"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
)

// recordHeader is the subset of evaluator's own record header line this command needs
// to confirm --record actually came from the --nodes/--pods/--seed/--rho run
// the caller named (round1 review, correctness Must): without this check, a
// mismatched --seed/--rho/--pods builds the wrong input version, silently
// misaligning the create_task-to-Request order (buildFragmentationSeries'
// own doc comment) and the arrival distribution, and still exits 0.
type recordHeader struct {
	Input struct {
		InputSeed    string  `json:"input_seed"`
		Rho          float64 `json:"rho"`
		TraceVersion string  `json:"trace_version"`
	} `json:"input"`
}

// expectedInput is the input version the caller's --nodes/--pods/--seed/--rho/
// --shrink flags actually built, to confirm against the record the caller
// paired them with: input_seed/rho/trace_version against its header
// (cmd/run/main.go does the same comparison when it builds a run's header in
// the first place), and Nodes against the GPU nodes it registers.
type expectedInput struct {
	InputSeed    string
	Rho          float64
	TraceVersion string
	Nodes        map[string]expectedNode
}

// expectedNode is one GPU node of the input version, in the two figures
// buildRow actually reads off the record's own register_node line (its GPUs
// and its CPU capacity, fgdNodeState).
type expectedNode struct {
	gpuCount int
	cpuMilli int64
}

// expectedNodesFromEvents reads the GPU nodes of the input version events
// describe: every created Node carrying fgd.CountAnnotationKey (scenarios/
// clusterdata's buildInputVersionNode puts the GPU count there, and
// evaluator's cluster.capacityOf turns that same annotation into the
// record's gpu-0..gpu-N resource_capacity keys).
func expectedNodesFromEvents(events []definition.Event) (map[string]expectedNode, error) {
	nodes := map[string]expectedNode{}
	for _, e := range events {
		if e.EventType() != definition.EventTypeCreate {
			continue
		}
		node, ok := e.Object().(*corev1.Node)
		if !ok {
			continue
		}
		raw, ok := node.GetAnnotations()[fgd.CountAnnotationKey]
		if !ok {
			continue
		}
		count, err := strconv.Atoi(raw)
		if err != nil {
			return nil, fmt.Errorf("node %s: invalid %s annotation %q: %w", node.Name, fgd.CountAnnotationKey, raw, err)
		}
		cpu := node.Status.Allocatable[corev1.ResourceCPU]
		nodes[node.Name] = expectedNode{gpuCount: count, cpuMilli: cpu.MilliValue()}
	}
	return nodes, nil
}

// validate fails when the record (its header, then the nodes its lines
// register) does not name the same input version as expected, instead of
// letting a mismatched run quietly produce a fragmentation series for the
// wrong input.
func (e expectedInput) validate(header recordHeader, lines []transitionLine) error {
	if header.Input.InputSeed != e.InputSeed {
		return fmt.Errorf("record's input_seed %q does not match --seed %q", header.Input.InputSeed, e.InputSeed)
	}
	if header.Input.Rho != e.Rho {
		return fmt.Errorf("record's rho %v does not match --rho %v", header.Input.Rho, e.Rho)
	}
	if header.Input.TraceVersion != e.TraceVersion {
		return fmt.Errorf("record's trace_version %q does not match --pods's trace version %q", header.Input.TraceVersion, e.TraceVersion)
	}
	return e.validateNodes(lines)
}

// validateNodes fails when the GPU nodes the record registers are not exactly
// the GPU nodes --nodes/--shrink/--seed built, with the same GPU count and CPU
// capacity (round2 review, correctness Must: the header check above left
// --nodes unchecked, and a --nodes the record's run did not use builds a
// different input version — BuildInputVersion draws from the same rand.Rand to
// shrink the node list and then to order the Pods, so a different node list
// also reorders the Pods — which silently misaligns the create_task-to-Request
// matching and still exits 0).
//
// Only GPU nodes are compared on both sides: the input version is built from
// clusterdata.FilterGPUNodes' GPU-only subset, and a node with no GPU at all
// takes no part in this series (fgdNodeState skips it).
func (e expectedInput) validateNodes(lines []transitionLine) error {
	registered, err := registeredGPUNodes(lines)
	if err != nil {
		return err
	}
	for _, name := range sortedKeys(e.Nodes) {
		want := e.Nodes[name]
		got, ok := registered[name]
		if !ok {
			return fmt.Errorf("record does not register GPU node %s, which --nodes (with --shrink/--seed) asked for", name)
		}
		if got != want {
			return fmt.Errorf(
				"record registers GPU node %s with %d GPU(s) and %d milli CPU, but --nodes asked for %d GPU(s) and %d milli CPU",
				name, got.gpuCount, got.cpuMilli, want.gpuCount, want.cpuMilli,
			)
		}
	}
	for _, name := range sortedKeys(registered) {
		if _, ok := e.Nodes[name]; !ok {
			return fmt.Errorf("record registers GPU node %s, which --nodes (with --shrink/--seed) did not ask for", name)
		}
	}
	return nil
}

func sortedKeys[V any](m map[string]V) []string {
	names := make([]string, 0, len(m))
	for name := range m {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}

// registeredGPUNodes reads the GPU nodes lines' register_node transitions
// declare, in the same two figures expectedNode carries. A node registered
// more than once keeps its latest capacity, the way the replay itself treats
// it.
func registeredGPUNodes(lines []transitionLine) (map[string]expectedNode, error) {
	nodes := map[string]expectedNode{}
	for _, tr := range lines {
		if tr.Operation != "register_node" || tr.State != "resource_capacity" {
			continue
		}
		capacity, err := parseResourceMap(tr.After)
		if err != nil {
			return nil, fmt.Errorf("node %s: %w", tr.ComponentID, err)
		}
		gpuCount := 0
		for k := range capacity {
			if gpuResourceKeyRE.MatchString(k) {
				gpuCount++
			}
		}
		if gpuCount == 0 {
			continue
		}
		nodes[tr.ComponentID] = expectedNode{gpuCount: gpuCount, cpuMilli: capacity["cpu"]}
	}
	return nodes, nil
}

// confirmRequestAgainstRecord fails when the request this create_task was
// matched to is not the request the record itself says the task made, judged
// by the one figure both sides carry: its CPU request (round3 review,
// correctness Must).
//
// The record's header names --pods only by its file name (trace_version), so
// without this check a Pod CSV whose *contents* were rewritten under the same
// name — the normal way an experiment varies its conditions — passes every
// other check while building a different input version: a different
// requests slice, in a different order, matched to the record's create_task
// transitions one-for-one anyway, producing a wrong fragmentation series at
// exit 0. This also catches a --nodes difference that changes nothing but the
// Pod order (BuildInputVersion draws node shrinking and Pod ordering from one
// rand.Rand), which comparing node capacity alone cannot see.
//
// CPU is the only figure to compare: a Pod's GPU share lives in its template
// annotations, which task_immutable never carries (buildFragmentationSeries'
// own doc comment), and fgd.Request holds no memory.
// index is the request's position in the input version's own Pod order, named
// in the error so the reader can find the Pod the two sides disagree about.
func confirmRequestAgainstRecord(tr transitionLine, request fgd.Request, index int) error {
	if tr.TaskImmutable == nil || tr.TaskImmutable.ResourceRequest == nil {
		return fmt.Errorf(
			"task %s: this transition carries no task_immutable.resource_request, so --pods cannot be confirmed against the record",
			tr.TaskID,
		)
	}
	raw, ok := tr.TaskImmutable.ResourceRequest["cpu"]
	if !ok {
		return fmt.Errorf("task %s: task_immutable.resource_request has no cpu, so --pods cannot be confirmed against the record", tr.TaskID)
	}
	q, err := resource.ParseQuantity(raw)
	if err != nil {
		return fmt.Errorf("task %s: invalid cpu quantity %q in task_immutable.resource_request: %w", tr.TaskID, raw, err)
	}
	if q.MilliValue() != request.MilliCPU {
		return fmt.Errorf(
			"task %s: record's cpu request is %d milli, but Pod %d of --pods's input version asks for %d milli; --pods is not the pod list this record's run used",
			tr.TaskID, q.MilliValue(), index, request.MilliCPU,
		)
	}
	return nil
}
