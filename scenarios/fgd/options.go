package fgd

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
}
