package fgd

import (
	"fmt"
	"strings"
)

const (
	OriginalTieBreak     = "tie-break"
	OriginalCPUOnlyScore = "cpu-only-score"
	OriginalAllNodes     = "all-nodes"
	originalAll          = "all"
)

// Options chooses, for each of three points, whether FGD does what the public
// implementation (hkust-adsl/kubernetes-scheduler-simulator) does instead of what this
// port does. The zero value is this port's own behavior.
type Options struct {
	// RankTieBreak chooses, among the nodes with the highest FGD score, the one that
	// comes first in a permutation of the nodes fixed by Seed, instead of leaving the
	// choice to kube-scheduler's random pick.
	RankTieBreak bool
	// CPUOnlyFragmentationScore scores a Pod that asks for no GPU by the fragmentation
	// change of the CPU it takes, instead of giving every node the top score.
	CPUOnlyFragmentationScore bool
	// ScoreAllNodes scores every node, instead of stopping at kube-scheduler's default
	// share of the nodes.
	ScoreAllNodes bool
	// Seed fixes the permutation RankTieBreak uses.
	Seed int64
}

// ParseOriginal reads a comma-separated list of the points to match to the public
// implementation: OriginalTieBreak, OriginalCPUOnlyScore, OriginalAllNodes, or "all"
// for the three. An empty list matches none.
func ParseOriginal(list string, seed int64) (Options, error) {
	o := Options{Seed: seed}
	for _, name := range strings.Split(list, ",") {
		switch name = strings.TrimSpace(name); name {
		case "":
		case OriginalTieBreak:
			o.RankTieBreak = true
		case OriginalCPUOnlyScore:
			o.CPUOnlyFragmentationScore = true
		case OriginalAllNodes:
			o.ScoreAllNodes = true
		case originalAll:
			o.RankTieBreak, o.CPUOnlyFragmentationScore, o.ScoreAllNodes = true, true, true
		default:
			return Options{}, fmt.Errorf("unknown point %q to match to the public implementation (known: %s, %s, %s, %s)", name, OriginalTieBreak, OriginalCPUOnlyScore, OriginalAllNodes, originalAll)
		}
	}
	return o, nil
}

// OriginalNames lists the points o matches to the public implementation, in a fixed order.
func (o Options) OriginalNames() []string {
	var names []string
	if o.RankTieBreak {
		names = append(names, OriginalTieBreak)
	}
	if o.CPUOnlyFragmentationScore {
		names = append(names, OriginalCPUOnlyScore)
	}
	if o.ScoreAllNodes {
		names = append(names, OriginalAllNodes)
	}
	return names
}
