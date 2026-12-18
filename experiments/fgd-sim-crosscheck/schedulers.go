package main

import (
	"sort"
	"strings"

	"github.com/pfnet/kube-scheduler-evaluator-reference/runner"
	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/alibababestfit"
	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/alibabadotprod"
	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/alibabagpuclustering"
	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/alibabagpupacking"
	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/alibabanameorder"
	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/alibabarandom"
	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/fgd"
	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/tiebreak"
)

const (
	fgdName                  = "fgd"
	fgdProfile               = "FGD"
	fgdRandomTieBreakName    = "fgd-random-tie-break"
	fgdRandomTieBreakProfile = "FGDRandomTieBreak"
)

type crosscheckScheduler struct {
	name    string
	profile string
	build   func(seed int64) runner.Builder
}

func extraSchedulers() []crosscheckScheduler {
	return []crosscheckScheduler{
		{alibabanameorder.Name, alibabanameorder.Profile, func(int64) runner.Builder { return runner.AlibabaNameOrder() }},
		{alibababestfit.Name, alibababestfit.Profile, func(int64) runner.Builder { return runner.AlibabaBestFit() }},
		{alibababestfit.NameRandomTieBreak, alibababestfit.ProfileRandomTieBreak, runner.AlibabaBestFitRandomTieBreak},
		{alibabadotprod.Name, alibabadotprod.Profile, func(int64) runner.Builder { return runner.AlibabaDotProd() }},
		{alibabadotprod.NameRandomTieBreak, alibabadotprod.ProfileRandomTieBreak, runner.AlibabaDotProdRandomTieBreak},
		{alibabagpupacking.Name, alibabagpupacking.Profile, func(int64) runner.Builder { return runner.AlibabaGpuPacking() }},
		{alibabagpupacking.NameRandomTieBreak, alibabagpupacking.ProfileRandomTieBreak, runner.AlibabaGpuPackingRandomTieBreak},
		{alibabagpuclustering.Name, alibabagpuclustering.Profile, func(int64) runner.Builder { return runner.AlibabaGpuClustering() }},
		{alibabagpuclustering.NameRandomTieBreak, alibabagpuclustering.ProfileRandomTieBreak, runner.AlibabaGpuClusteringRandomTieBreak},
		{alibabarandom.Name, alibabarandom.Profile, runner.AlibabaRandom},
		{fgdRandomTieBreakName, fgdRandomTieBreakProfile, func(seed int64) runner.Builder {
			return described(fgdRandomTieBreakProfile, runner.FGDWithArrivals(fgd.Options{TieBreak: tiebreak.ByRandom(seed)}, fgd.BaseRequestsFromEvents))
		}},
	}
}

func extraRegistry(seed int64) runner.Registry {
	registry := runner.Registry{}
	for _, s := range extraSchedulers() {
		registry[s.name] = s.build(seed)
	}
	return registry
}

func convertibleProfiles() map[string]string {
	profiles := map[string]string{fgdName: fgdProfile}
	for _, s := range extraSchedulers() {
		profiles[s.name] = s.profile
	}
	return profiles
}

func convertibleNames() string {
	profiles := convertibleProfiles()
	names := make([]string, 0, len(profiles))
	for name := range profiles {
		names = append(names, name)
	}
	sort.Strings(names)
	return strings.Join(names, ", ")
}
