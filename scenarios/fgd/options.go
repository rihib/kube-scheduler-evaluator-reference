package fgd

import "github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/tiebreak"

type Options struct {
	// TieBreak chooses, among the nodes with the highest FGD score, the one the rule
	// ranks first, instead of leaving the choice to kube-scheduler's random pick.
	TieBreak tiebreak.Rule
}
