package main

import (
	"sort"
	"strconv"

	"github.com/pfnet/kube-scheduler-evaluator-reference/internal/transitionlog"
)

type replay struct {
	nodes []string
	ranks []float64
}

func placementRanks(recordText string) ([]float64, error) {
	lines, err := transitionlog.Parse(recordText)
	if err != nil {
		return nil, err
	}
	r := &replay{}
	for _, tr := range lines {
		r.apply(tr)
	}
	return r.ranks, nil
}

func (r *replay) apply(tr transitionlog.Line) {
	switch {
	case tr.Operation == "register_node" && tr.State == "resource_capacity":
		r.nodes = append(r.nodes, tr.ComponentID)
	case tr.Operation == "assign_node" && tr.State == "allocated_resource":
		names := append([]string(nil), r.nodes...)
		sort.Strings(names)
		r.ranks = append(r.ranks, float64(sort.SearchStrings(names, tr.ComponentID))/float64(len(names)))
	}
}

func summarize(ranks []float64) (median, mean string) {
	if len(ranks) == 0 {
		return "", ""
	}
	sorted := append([]float64(nil), ranks...)
	sort.Float64s(sorted)
	var sum float64
	for _, r := range ranks {
		sum += r
	}
	format := func(v float64) string { return strconv.FormatFloat(v, 'g', -1, 64) }
	return format(sorted[len(sorted)/2]), format(sum / float64(len(ranks)))
}
