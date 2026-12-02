// Package adapter defines the adapters this repository's experiments pass to the
// evaluator: the evaluator's definition.Adapter, plus a way to choose which of a node's
// keys a Pod's request is placed on.
package adapter

import (
	"fmt"
	"sort"
	"strconv"
	"strings"

	"github.com/pfnet/kube-scheduler-evaluator/pkg/definition"
)

const keySeparator = "#"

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
func Key(kind string, index int) string { return kind + keySeparator + strconv.Itoa(index) }

// ParseKey reads a key Key made. ok is false for any other name.
func ParseKey(name string) (kind string, index int, ok bool) {
	kind, number, found := strings.Cut(name, keySeparator)
	if !found || kind == "" {
		return "", 0, false
	}
	index, err := strconv.Atoi(number)
	if err != nil || index < 0 || strconv.Itoa(index) != number {
		return "", 0, false
	}
	return kind, index, true
}

// ForEvaluator returns as as the evaluator's adapters.
func ForEvaluator(as []Adapter) []definition.Adapter {
	out := make([]definition.Adapter, len(as))
	for i, a := range as {
		out[i] = a
	}
	return out
}

// IndexesOf lists the numbers of the keys of kind that r holds, in ascending order. Keys
// of other kinds (and names that are no adapter's key, such as "cpu") are left out. A
// key that is written as one of kind's but does not read as one is an error: leaving it
// out would hide it.
func IndexesOf(kind string, r definition.Resources) ([]int, error) {
	var indexes []int
	for _, name := range r.Names() {
		if !strings.HasPrefix(name, kind+keySeparator) {
			continue
		}
		k, index, ok := ParseKey(name)
		if !ok || k != kind {
			return nil, fmt.Errorf("adapter: the key %q does not read as a key of %q (%s)", name, kind, Key(kind, 0))
		}
		indexes = append(indexes, index)
	}
	sort.Ints(indexes)
	return indexes, nil
}

// IndexesOfAll lists the numbers of allocation's keys in ascending order, like
// IndexesOf, but every key must be one of kind's: an adapter writing its allocation
// must not drop a key it does not own without a word.
func IndexesOfAll(kind string, allocation definition.Resources) ([]int, error) {
	indexes, err := IndexesOf(kind, allocation)
	if err != nil {
		return nil, err
	}
	if len(indexes) != len(allocation.Names()) {
		return nil, fmt.Errorf("adapter: the allocation %v holds a key that is not a key of %q", allocation, kind)
	}
	return indexes, nil
}
