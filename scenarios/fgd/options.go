package fgd

import (
	"fmt"
	"strings"

	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/tiebreak"
)

const OriginalTieBreak = "tie-break"

// Options chooses whether FGD does what the public implementation
// (hkust-adsl/kubernetes-scheduler-simulator) does instead of what this port does. The
// zero value is this port's own behavior.
type Options struct {
	// TieBreak chooses, among the nodes with the highest FGD score, the one the rule
	// ranks first, instead of leaving the choice to kube-scheduler's random pick.
	TieBreak tiebreak.Rule
}

// ParseOriginal reads a comma-separated list of the points to match to the public
// implementation: OriginalTieBreak. An empty list matches none.
func ParseOriginal(list string, seed int64) (Options, error) {
	var o Options
	for _, name := range strings.Split(list, ",") {
		switch name = strings.TrimSpace(name); name {
		case "":
		case OriginalTieBreak:
			o.TieBreak = tiebreak.BySeed(seed)
		default:
			return Options{}, fmt.Errorf("unknown point %q to match to the public implementation (known: %s)", name, OriginalTieBreak)
		}
	}
	return o, nil
}

// OriginalNames lists the points o matches to the public implementation.
func (o Options) OriginalNames() []string {
	if o.TieBreak.IsSet() {
		return []string{OriginalTieBreak}
	}
	return nil
}
