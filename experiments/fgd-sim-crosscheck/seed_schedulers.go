package main

import (
	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/alibababestfit"
	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/alibabadotprod"
	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/alibabagpuclustering"
	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/alibabagpupacking"
	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/alibabanameorder"
	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/alibabarandom"
)

type seedScheduler struct {
	name           string
	profile        string
	policy         []string
	fork           bool
	randomTieBreak bool
	scorer         string
	ranked         bool
}

func seedSchedulers() []seedScheduler {
	fgdPolicy := []string{"-FGD", "1000", "-gpusel", "FGD", "-dimext", "share", "-norm", "max"}
	bestFitPolicy := []string{"-BestFit", "1000"}
	dotProdPolicy := []string{"-DotProd", "1000", "-gpusel", "best", "-dimext", "merge", "-norm", "max"}
	gpuPackingPolicy := []string{"-GpuPacking", "1000"}
	gpuClusteringPolicy := []string{"-GpuClustering", "1000"}
	return []seedScheduler{
		{name: fgdName, profile: fgdProfile, policy: fgdPolicy, scorer: "FGDScore", ranked: true},
		{name: alibabanameorder.Name, profile: alibabanameorder.Profile, policy: []string{"-gpusel", "best"}},
		{name: alibababestfit.Name, profile: alibababestfit.Profile, policy: bestFitPolicy, scorer: "BestFitScore", ranked: true},
		{name: alibabadotprod.Name, profile: alibabadotprod.Profile, policy: dotProdPolicy, scorer: "DotProductScore", ranked: true},
		{name: alibabagpupacking.Name, profile: alibabagpupacking.Profile, policy: gpuPackingPolicy, scorer: "GpuPackingScore", ranked: true},
		{name: alibabagpuclustering.Name, profile: alibabagpuclustering.Profile, policy: gpuClusteringPolicy, scorer: "GpuClusteringScore", ranked: true},
		{name: alibabarandom.Name, profile: alibabarandom.Profile, policy: []string{"-Random", "1000", "-gpusel", "random"}, fork: true, ranked: true},
		{name: fgdRandomTieBreakName, profile: fgdRandomTieBreakProfile, policy: fgdPolicy, fork: true, randomTieBreak: true},
		{name: alibababestfit.NameRandomTieBreak, profile: alibababestfit.ProfileRandomTieBreak, policy: bestFitPolicy, fork: true, randomTieBreak: true},
		{name: alibabadotprod.NameRandomTieBreak, profile: alibabadotprod.ProfileRandomTieBreak, policy: dotProdPolicy, fork: true, randomTieBreak: true},
		{name: alibabagpupacking.NameRandomTieBreak, profile: alibabagpupacking.ProfileRandomTieBreak, policy: gpuPackingPolicy, fork: true, randomTieBreak: true},
		{name: alibabagpuclustering.NameRandomTieBreak, profile: alibabagpuclustering.ProfileRandomTieBreak, policy: gpuClusteringPolicy, fork: true, randomTieBreak: true},
	}
}

func (s seedScheduler) logsScores() bool { return s.scorer != "" }
