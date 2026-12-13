package fragmentation

import "testing"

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

func TestBuildDistribution_OfEquallyFrequentClassesKeepsTheOneWithTheLargerRequestFirst(t *testing.T) {
	big := Request{MilliCPU: 8000, MilliGPU: 320, GPUCount: 1}
	small := Request{MilliCPU: 4152, MilliGPU: 550, GPUCount: 1}
	var requests []Request
	requests = append(requests, repeatRequest(Request{MilliCPU: 1000, MilliGPU: 1000, GPUCount: 1}, 90)...)
	requests = append(requests, repeatRequest(small, 5)...)
	requests = append(requests, repeatRequest(big, 5)...)

	dist := BuildDistribution(requests)

	if len(dist) != 2 || dist[1].Request != big {
		t.Errorf("dist = %+v, want the 90-pod class and then the larger of the two 5-pod classes (the original simulator keeps the one it sorts first, the larger request)", dist)
	}
}

func TestBuildDistribution_WeightIsTheClassShareOfAllPodsOverTheKeptShareAsTheOriginalSimulatorComputesIt(t *testing.T) {
	a := Request{MilliCPU: 1000, MilliGPU: 1000, GPUCount: 1}
	b := Request{MilliCPU: 2000, MilliGPU: 1000, GPUCount: 1}
	var requests []Request
	requests = append(requests, repeatRequest(a, 51)...)
	requests = append(requests, repeatRequest(b, 45)...)
	for cpu := int64(1); cpu <= 4; cpu++ {
		requests = append(requests, Request{MilliCPU: cpu})
	}

	dist := BuildDistribution(requests)

	if len(dist) != 2 {
		t.Fatalf("len(dist) = %d, want 2: %+v", len(dist), dist)
	}
	if got, want := dist[1].Weight, 0.46875000000000006; got != want {
		t.Errorf("weight of the 45-pod class = %v, want exactly %v ((45/100)/(96/100), the way the original simulator divides, not 45/96)", got, want)
	}
}
