package fgd

import "testing"

// repeatRequest returns n copies of r, the shape BuildDistribution's caller passes: one
// Request per Pod the run submits.
func repeatRequest(r Request, n int) []Request {
	out := make([]Request, n)
	for i := range out {
		out[i] = r
	}
	return out
}

func approxEqual(a, b float64) bool {
	const eps = 1e-9
	diff := a - b
	if diff < 0 {
		diff = -diff
	}
	return diff < eps
}

// クラスは出現の多い順に並び、累積が95%に達したクラスまでを使う。4クラスの
// 出現数が50・30・15・5（累積比50%・80%・95%・100%）なら、95%にちょうど達する
// 3番目のクラスまでを残し、5件だけの最少のクラスは落とす。残したクラスの重みは、
// 残した95件に対する比で正規化する。
func TestBuildDistribution_KeepsClassesUpToCumulative95Percent(t *testing.T) {
	cpuOnly := Request{MilliCPU: 1000}
	sharedGPU := Request{MilliCPU: 2000, MilliGPU: 500, GPUCount: 1}
	wholeGPU := Request{MilliCPU: 4000, MilliGPU: 1000, GPUCount: 1}
	multiGPU := Request{MilliCPU: 8000, MilliGPU: 1000, GPUCount: 2}

	var requests []Request
	requests = append(requests, repeatRequest(cpuOnly, 50)...)
	requests = append(requests, repeatRequest(sharedGPU, 30)...)
	requests = append(requests, repeatRequest(wholeGPU, 15)...)
	requests = append(requests, repeatRequest(multiGPU, 5)...)

	dist := BuildDistribution(requests)

	if len(dist) != 3 {
		t.Fatalf("len(dist) = %d, want 3 (the 5-pod class must be dropped): %+v", len(dist), dist)
	}
	weightOf := func(r Request) (float64, bool) {
		for _, cw := range dist {
			if cw.Request == r {
				return cw.Weight, true
			}
		}
		return 0, false
	}
	for _, tc := range []struct {
		name string
		req  Request
		want float64
	}{
		{"cpuOnly", cpuOnly, 50.0 / 95.0},
		{"sharedGPU", sharedGPU, 30.0 / 95.0},
		{"wholeGPU", wholeGPU, 15.0 / 95.0},
	} {
		got, ok := weightOf(tc.req)
		if !ok {
			t.Fatalf("%s class missing from distribution: %+v", tc.name, dist)
		}
		if !approxEqual(got, tc.want) {
			t.Errorf("%s weight = %v, want %v", tc.name, got, tc.want)
		}
	}
	if _, ok := weightOf(multiGPU); ok {
		t.Errorf("multiGPU class (5/100 = 5%%, pushes cumulative past 95%% only after being included) must be dropped, but is present: %+v", dist)
	}
}

// 重みは出現した Pod の件数だけで決まり、GPU の枚数で重みをつけない
// （decisions.md「GPU の枚数で重みをつけない」）。1 枚要求のクラスと 4 枚要求の
// クラスが同数（10件ずつ）出現したら、重みは等しくなる。
func TestBuildDistribution_DoesNotWeightByGPUCount(t *testing.T) {
	oneGPU := Request{MilliCPU: 1000, MilliGPU: 1000, GPUCount: 1}
	fourGPU := Request{MilliCPU: 1000, MilliGPU: 1000, GPUCount: 4}

	var requests []Request
	requests = append(requests, repeatRequest(oneGPU, 10)...)
	requests = append(requests, repeatRequest(fourGPU, 10)...)

	dist := BuildDistribution(requests)

	weights := map[Request]float64{}
	for _, cw := range dist {
		weights[cw.Request] = cw.Weight
	}
	if !approxEqual(weights[oneGPU], 0.5) || !approxEqual(weights[fourGPU], 0.5) {
		t.Errorf("weights = %+v, want both classes weighted 0.5 (equal occurrence count, GPU count ignored)", weights)
	}
}

// CPU だけの Pod（GPUCount が 0）も、ほかのクラスと同じようにクラスの一つになる
// （decisions.md「CPU だけの Pod も含める」）。
func TestBuildDistribution_IncludesCPUOnlyPods(t *testing.T) {
	cpuOnly := Request{MilliCPU: 500}
	dist := BuildDistribution(repeatRequest(cpuOnly, 3))

	if len(dist) != 1 || dist[0].Request != cpuOnly {
		t.Fatalf("dist = %+v, want a single class %+v with weight 1", dist, cpuOnly)
	}
	if !approxEqual(dist[0].Weight, 1.0) {
		t.Errorf("weight = %v, want 1.0", dist[0].Weight)
	}
}
