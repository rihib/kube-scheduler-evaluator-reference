package fgd

import (
	"fmt"
	"strings"
)

const OriginalTieBreak = "tie-break"

// Options chooses whether FGD does what the public implementation
// (hkust-adsl/kubernetes-scheduler-simulator) does instead of what this port does. The
// zero value is this port's own behavior.
type Options struct {
	// RankTieBreak chooses, among the nodes with the highest FGD score, the one that
	// comes first in a permutation of the nodes fixed by Seed, instead of leaving the
	// choice to kube-scheduler's random pick.
	RankTieBreak bool
	// Seed fixes the permutation RankTieBreak uses.
	Seed int64
	// NameTieBreak chooses, among the nodes with the highest FGD score, the one with the
	// smallest name, and makes kube-scheduler score every node however many there are.
	NameTieBreak bool
}

// ParseOriginal reads a comma-separated list of the points to match to the public
// implementation: OriginalTieBreak. An empty list matches none.
func ParseOriginal(list string, seed int64) (Options, error) {
	o := Options{Seed: seed}
	for _, name := range strings.Split(list, ",") {
		switch name = strings.TrimSpace(name); name {
		case "":
		case OriginalTieBreak:
			o.RankTieBreak = true
		default:
			return Options{}, fmt.Errorf("unknown point %q to match to the public implementation (known: %s)", name, OriginalTieBreak)
		}
	}
	return o, nil
}

// OriginalNames lists the points o matches to the public implementation.
func (o Options) OriginalNames() []string {
	if o.RankTieBreak {
		return []string{OriginalTieBreak}
	}
	return nil
}
