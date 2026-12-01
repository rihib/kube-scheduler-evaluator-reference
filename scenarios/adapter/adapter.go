// Package adapter defines the adapters this repository's experiments pass to the
// evaluator: the evaluator's definition.Adapter, plus a way to choose which of a node's
// keys a Pod's request is placed on.
package adapter

import (
	"github.com/pfnet/kube-scheduler-evaluator/pkg/definition"
)

// Adapter is a definition.Adapter whose node keys are named Key(Kind(), n), one for each
// item the adapter counts on a node.
type Adapter interface {
	definition.Adapter
	// Choose picks, from the keys free holds (the free resources of one node), an
	// allocation that satisfies detail. ok is false if free cannot supply what detail
	// asks for. A scheduler for which the choice is part of its own judgment chooses for
	// itself instead of calling Choose.
	Choose(free definition.Resources, detail definition.RequestDetail) (allocation definition.Resources, ok bool, err error)
}

// Key returns the key of the index-th item of kind.
func Key(kind string, index int) string { return "" }

// ParseKey reads a key Key made. ok is false for any other name.
func ParseKey(name string) (kind string, index int, ok bool) { return "", 0, false }

// ForEvaluator returns as as the evaluator's adapters.
func ForEvaluator(as []Adapter) []definition.Adapter { return nil }
