// Command fragrate reads one scheduler's transition record and writes the
// time series of its cluster's fragmentation rate, free GPU, and pending
// GPU-request total (units/U07.md), for aggregate.py's
// 断片化率/待機しているPodのGPUの要求の合計 metrics.
package main

import (
	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/fgd"
)

// seriesRow is one time point of the series buildFragmentationSeries writes:
// the amount of fragmentation (R3's FragmentationAmount, summed over every
// GPU node), the cluster's total free GPU share, and the total GPU share
// requested by Pods still pending at this time, all in milli-GPU units
// (decisions.md "1枚の容量は1000milliとする").
type seriesRow struct {
	Time                     string
	FragmentationAmountMilli int64
	GPUFreeMilli             int64
	PendingGPURequestMilli   int64
}

// buildFragmentationSeries replays recordText's transitions (one scheduler's
// run) and, at each distinct virtual time, computes seriesRow against dist
// (FGD's arrival task distribution, built by the caller from requests, the
// same ordered list of every Pod's fgd.Request this run submitted,
// decisions.md "U05で移植したFGDの断片化の計算を、断片化率の時系列のコマンドで
// 使う"). requests must be in the same order the record's create_task
// transitions name new tasks, so the i-th create_task is matched to the i-th
// request (the record itself carries no GPU-share request for a still-
// pending Pod: scenarios/clusterdata's buildInputVersionJob puts it only in
// the Pod template's own annotations, which create_task's task_immutable
// does not carry).
func buildFragmentationSeries(recordText string, requests []fgd.Request) ([]seriesRow, error) {
	return nil, nil
}
