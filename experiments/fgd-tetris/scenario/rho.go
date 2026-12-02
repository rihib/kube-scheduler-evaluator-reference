package scenario

import (
	"fmt"

	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/clusterdata"
)

// ResourceRho is the load factor (rho,
// definition A) for each of the three resources rho is computed over, and
// their maximum, which is rho itself.
type ResourceRho struct {
	CPUMilli  float64
	MemoryMiB float64
	GPU       float64
}

// Max is rho itself: the maximum of the three resources' ratios.
func (r ResourceRho) Max() float64 {
	return max(r.CPUMilli, r.MemoryMiB, r.GPU)
}

type resourceTotals struct {
	cpuMilli  float64
	memoryMiB float64
	gpu       float64
}

func submissionPeriodBounds(pods []clusterdata.PodRecord) (start, end int64) {
	if len(pods) == 0 {
		return 0, 0
	}
	start, end = pods[0].CreationTime, pods[0].CreationTime
	for _, p := range pods[1:] {
		if p.CreationTime < start {
			start = p.CreationTime
		}
		if p.CreationTime > end {
			end = p.CreationTime
		}
	}
	return start, end
}

func demandAtMultiplier(pods []clusterdata.PodRecord, periodStart int64, periodBeforeScaling, multiplier float64) resourceTotals {
	var t resourceTotals
	for _, p := range pods {
		gap := periodBeforeScaling - float64(p.CreationTime-periodStart)
		duration := float64(p.DeletionTime - p.ScheduledTime)

		overlap := gap * multiplier
		if overlap < 0 {
			overlap = 0
		}
		if overlap > duration {
			overlap = duration
		}

		effectiveGPU := float64(p.GPUCount) * float64(p.GPUMilli) / 1000.0

		t.cpuMilli += float64(p.CPUMilli) * overlap
		t.memoryMiB += float64(p.MemoryMiB) * overlap
		t.gpu += effectiveGPU * overlap
	}
	return t
}

func nodeCapacityTotals(nodes []clusterdata.NodeRecord) resourceTotals {
	var t resourceTotals
	for _, n := range nodes {
		t.cpuMilli += float64(n.CPUMilli)
		t.memoryMiB += float64(n.MemoryMiB)
		t.gpu += float64(n.GPUCount)
	}
	return t
}

func rhoPerResource(demand, capacity resourceTotals, periodSeconds float64) ResourceRho {
	if periodSeconds <= 0 {
		return ResourceRho{}
	}
	var r ResourceRho
	if capacity.cpuMilli > 0 {
		r.CPUMilli = demand.cpuMilli / (capacity.cpuMilli * periodSeconds)
	}
	if capacity.memoryMiB > 0 {
		r.MemoryMiB = demand.memoryMiB / (capacity.memoryMiB * periodSeconds)
	}
	if capacity.gpu > 0 {
		r.GPU = demand.gpu / (capacity.gpu * periodSeconds)
	}
	return r
}

func rhoAtMultiplier(pods []clusterdata.PodRecord, capacity resourceTotals, periodStart int64, periodBeforeScaling, multiplier float64) float64 {
	periodSeconds := periodBeforeScaling * multiplier
	if periodSeconds <= 0 {
		return 0
	}
	demand := demandAtMultiplier(pods, periodStart, periodBeforeScaling, multiplier)
	return rhoPerResource(demand, capacity, periodSeconds).Max()
}

func findMultiplier(pods []clusterdata.PodRecord, capacity resourceTotals, periodStart int64, periodBeforeScaling, targetRho float64) (float64, error) {
	const (
		lowMultiplier = 1e-9
		maxHigh       = 1e18
		iterations    = 200
	)

	rhoAtLow := rhoAtMultiplier(pods, capacity, periodStart, periodBeforeScaling, lowMultiplier)
	if rhoAtLow < targetRho {
		return 0, fmt.Errorf("scenario: target rho %v is unreachable; even at the shortest reachable submission period, rho is only %v", targetRho, rhoAtLow)
	}

	low, high := lowMultiplier, 1.0
	for rhoAtMultiplier(pods, capacity, periodStart, periodBeforeScaling, high) > targetRho {
		high *= 2
		if high > maxHigh {
			return 0, fmt.Errorf("scenario: could not find a multiplier reaching target rho %v", targetRho)
		}
	}

	for i := 0; i < iterations; i++ {
		mid := (low + high) / 2
		if rhoAtMultiplier(pods, capacity, periodStart, periodBeforeScaling, mid) > targetRho {
			low = mid
		} else {
			high = mid
		}
	}

	return (low + high) / 2, nil
}
