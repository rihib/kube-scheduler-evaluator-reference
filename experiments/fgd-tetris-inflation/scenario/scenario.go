package scenario

import (
	"errors"
	"fmt"
	"io"
	"math"
	"math/rand"
	"strconv"
	"strings"
	"time"

	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/alibaba"
	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/clusterdata"
	"github.com/pfnet/kube-scheduler-evaluator/pkg/definition"
	corev1 "k8s.io/api/core/v1"
)

type Params struct {
	Seed          int64
	Inflation     float64
	Interval      time.Duration
	DurationScale float64
}

var ErrSubmissionNotBeforeShortestPodFinishes = errors.New("scenario: submission does not end before the shortest pod finishes")

func Build(nodesCSV, podsCSV io.Reader, p Params) ([]definition.Event, error) {
	records, err := clusterdata.ReadNodes(nodesCSV)
	if err != nil {
		return nil, err
	}
	pods, err := clusterdata.ReadPods(podsCSV)
	if err != nil {
		return nil, err
	}
	rng := rand.New(rand.NewSource(p.Seed))
	pods = withoutPending(pods)
	rng.Shuffle(len(pods), func(i, j int) { pods[i], pods[j] = pods[j], pods[i] })

	var gpuNodes []clusterdata.NodeRecord
	var capacityMilli int64
	for _, n := range records {
		if n.GPUCount > 0 {
			capacityMilli += n.GPUCount * 1000
			gpuNodes = append(gpuNodes, n)
		}
	}

	if !anyGPURequest(pods) {
		return nil, errors.New("scenario: no pod asks for a GPU, so there is nothing to inflate")
	}
	inflated := inflate(pods, capacityMilli, p.Inflation, rng)
	if err := checkSubmissionEndsBeforeShortestPodFinishes(inflated, p); err != nil {
		return nil, err
	}

	var events []definition.Event
	var nodes []*corev1.Node
	prefixes := rng.Perm(len(gpuNodes))
	for i, n := range gpuNodes {
		n.Name = fmt.Sprintf("%04d-", prefixes[i]) + n.Name
		node := alibaba.NewNode(n)
		nodes = append(nodes, node)
		events = append(events, definition.NewEvent(definition.EventTypeCreate, node, 0))
	}
	for i, pod := range inflated {
		interval := p.Interval
		if i == 0 {
			interval = 0
		}
		job := alibaba.NewReplicaSet(pod, p.DurationScale)
		if i >= len(pods) {
			alibaba.MarkAdded(job)
		}
		events = append(events, definition.NewEvent(definition.EventTypeCreate, job, interval))
	}
	events = append(events, clusterdata.NodeDeleteEvents(nodes)...)
	return events, nil
}

func checkSubmissionEndsBeforeShortestPodFinishes(pods []clusterdata.PodRecord, p Params) error {
	shortestTraceSeconds := math.Inf(1)
	for _, pod := range pods {
		shortestTraceSeconds = math.Min(shortestTraceSeconds, float64(pod.DeletionTime-pod.ScheduledTime))
	}
	gaps := float64(len(pods) - 1)
	lastSubmission := gaps * p.Interval.Seconds()
	shortest := shortestTraceSeconds * p.DurationScale
	if lastSubmission < shortest {
		return nil
	}
	return fmt.Errorf(
		"%w: %d pods, shortest execution duration %v, last pod is submitted at %v; use --interval below %v or --duration-scale above %v",
		ErrSubmissionNotBeforeShortestPodFinishes, len(pods), seconds(shortest), seconds(lastSubmission),
		seconds(shortest/gaps), strconv.FormatFloat(lastSubmission/shortestTraceSeconds, 'g', -1, 64),
	)
}

func seconds(s float64) time.Duration {
	return time.Duration(s * float64(time.Second))
}

func anyGPURequest(pods []clusterdata.PodRecord) bool {
	for _, p := range pods {
		if gpuRequestMilli(p) > 0 {
			return true
		}
	}
	return false
}

func withoutPending(pods []clusterdata.PodRecord) []clusterdata.PodRecord {
	var kept []clusterdata.PodRecord
	for _, p := range pods {
		if !strings.EqualFold(p.Phase, "Pending") {
			kept = append(kept, p)
		}
	}
	return kept
}

func gpuRequestMilli(p clusterdata.PodRecord) int64 {
	return p.GPUMilli * p.GPUCount
}

func inflate(pods []clusterdata.PodRecord, capacityMilli int64, inflation float64, rng *rand.Rand) []clusterdata.PodRecord {
	limit := float64(capacityMilli) * inflation
	total := int64(0)
	for _, p := range pods {
		total += gpuRequestMilli(p)
	}
	result := append([]clusterdata.PodRecord(nil), pods...)
	for copies := 1; ; copies++ {
		picked := pods[rng.Intn(len(pods))]
		if float64(total+gpuRequestMilli(picked)) > limit {
			return result
		}
		total += gpuRequestMilli(picked)
		picked.Name = fmt.Sprintf("%s-copy-%d", picked.Name, copies)
		result = append(result, picked)
	}
}
