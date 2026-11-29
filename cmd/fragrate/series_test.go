package main

import (
	"testing"

	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/fgd"
)

const recordText = `{"evaluation_id":"eval-1"}
{"time":"2024-01-01T00:00:00.000000000Z","seq":1,"operation":"register_node","component_id":"node-1","state":"resource_capacity","after":{"cpu":"1","gpu-0":"1"}}
{"time":"2024-01-01T00:00:00.000000000Z","seq":2,"operation":"create_task","component_id":"instance-1","task_id":"task-1","state":"instance_status","after":"pending"}
{"time":"2024-01-01T00:00:10.000000000Z","seq":3,"operation":"assign_node","component_id":"instance-1","task_id":"task-1","state":"assigned_node","after":"node-1"}
{"time":"2024-01-01T00:00:10.000000000Z","seq":4,"operation":"assign_node","component_id":"node-1","task_id":"task-1","state":"allocated_resource","state_key":"instance-1","after":{"cpu":"0","gpu-0":"500m"}}
{"time":"2024-01-01T00:00:10.000000000Z","seq":5,"operation":"start","component_id":"instance-1","task_id":"task-1","state":"instance_status","before":"pending","after":"running"}
`

// 1つのGPU共有Pod（半分の要求）が、1本のGPUを持つノードに投入され、10秒後に
// bindされる。buildFragmentationSeriesは、各時点でのノードの空きGPU、断片化の量
// （R3の移植をそのまま使う）、待機中のPodのGPU要求の合計を、記録から組み立てる。
func TestBuildFragmentationSeries_TracksFreeGPUAndPendingRequestOverTime(t *testing.T) {
	requests := []fgd.Request{{MilliCPU: 0, MilliGPU: 500, GPUCount: 1}}

	rows, err := buildFragmentationSeries(recordText, requests)
	if err != nil {
		t.Fatalf("buildFragmentationSeries() error = %v", err)
	}
	if len(rows) != 2 {
		t.Fatalf("len(rows) = %d, want 2: %+v", len(rows), rows)
	}

	// t=0: ノードは空、Podは待機中（半分のGPUを要求）。
	if rows[0].GPUFreeMilli != 1000 {
		t.Errorf("rows[0].GPUFreeMilli = %d, want 1000", rows[0].GPUFreeMilli)
	}
	if rows[0].FragmentationAmountMilli != 0 {
		t.Errorf("rows[0].FragmentationAmountMilli = %d, want 0", rows[0].FragmentationAmountMilli)
	}
	if rows[0].PendingGPURequestMilli != 500 {
		t.Errorf("rows[0].PendingGPURequestMilli = %d, want 500", rows[0].PendingGPURequestMilli)
	}

	// t=10: bindされ、半分のGPUが割り当てられ、Podは待機中でなくなる。
	if rows[1].GPUFreeMilli != 500 {
		t.Errorf("rows[1].GPUFreeMilli = %d, want 500", rows[1].GPUFreeMilli)
	}
	if rows[1].PendingGPURequestMilli != 0 {
		t.Errorf("rows[1].PendingGPURequestMilli = %d, want 0", rows[1].PendingGPURequestMilli)
	}
}

// 記録のJSONが壊れていると、エラーを返す。
func TestBuildFragmentationSeries_FailsOnMalformedRecord(t *testing.T) {
	_, err := buildFragmentationSeries("not json at all\n", nil)
	if err == nil {
		t.Fatal("buildFragmentationSeries() error = nil, want an error")
	}
}
