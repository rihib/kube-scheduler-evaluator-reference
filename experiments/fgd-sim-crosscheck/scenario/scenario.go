package scenario

import (
	"errors"
	"fmt"
	"io"
	"math/rand"
	"sort"
	"time"

	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/alibaba"
	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/clusterdata"
	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/consts"
	"github.com/pfnet/kube-scheduler-evaluator/pkg/definition"
	corev1 "k8s.io/api/core/v1"
)

const drawsTakenByTheSimulatorStartup = 10

type Params struct {
	Seed      int64
	Inflation float64
	Delta     time.Duration
}

func Build(nodesYAML, podsYAML io.Reader, p Params) ([]definition.Event, error) {
	nodes, err := readNodes(nodesYAML)
	if err != nil {
		return nil, err
	}
	pods, err := readPods(podsYAML)
	if err != nil {
		return nil, err
	}

	rng := rand.New(rand.NewSource(p.Seed))
	rng.Int()
	sort.Slice(pods, func(i, j int) bool { return pods[i].Name < pods[j].Name })
	trace := append([]clusterdata.PodRecord(nil), pods...)
	rng.Shuffle(len(pods), func(i, j int) { pods[i], pods[j] = pods[j], pods[i] })

	var capacityMilli int64
	for _, n := range nodes {
		capacityMilli += n.record.GPUCount * alibaba.GPUMilli
	}
	tuned, err := tuneUp(trace, pods, capacityMilli, p.Inflation, rng)
	if err != nil {
		return nil, err
	}

	for range drawsTakenByTheSimulatorStartup {
		rng.Int63()
	}
	sort.Slice(nodes, func(i, j int) bool { return nodes[i].record.Name < nodes[j].record.Name })
	prefixes := rng.Perm(len(nodes))

	var events []definition.Event
	for i, n := range nodes {
		n.record.Name = fmt.Sprintf("%04d-", prefixes[i]) + n.record.Name
		events = append(events, definition.NewEvent(definition.EventTypeCreate, n.build(), 0))
	}
	for i, pod := range append(pods, tuned...) {
		interval := p.Delta
		if i == 0 {
			interval = 0
		}
		job := alibaba.NewReplicaSet(pod, 1)
		job.Namespace = pod.Name
		delete(job.Spec.Template.Annotations, definition.ExecutionDurationAnnotationKey(consts.UserID))
		if i >= len(pods) {
			alibaba.MarkAdded(job)
		}
		events = append(events, definition.NewEvent(definition.EventTypeCreate, job, interval))
	}
	return events, nil
}

func tuneUp(trace, submitted []clusterdata.PodRecord, capacityMilli int64, inflation float64, rng *rand.Rand) ([]clusterdata.PodRecord, error) {
	target := inflation * float64(capacityMilli)
	var total int64
	for _, p := range submitted {
		total += p.GPUMilli * p.GPUCount
	}
	if total == 0 {
		return nil, errors.New("scenario: no pod asks for a GPU, so there is nothing to add pods up to")
	}
	if float64(total) > target {
		return nil, fmt.Errorf("scenario: the pods already ask for %d milli GPU, more than the %v milli the inflation allows; the original simulator removes pods then, which this experiment does not rebuild", total, target)
	}
	var tuned []clusterdata.PodRecord
	if float64(total) == target {
		return tuned, nil
	}
	for {
		picked := trace[rng.Intn(len(trace))]
		picked.Name = fmt.Sprintf("%s-tuned-%d", picked.Name, len(tuned))
		if float64(total+picked.GPUMilli) > target {
			return tuned, nil
		}
		total += picked.GPUMilli * picked.GPUCount
		tuned = append(tuned, picked)
	}
}

type nodeSpec struct {
	record      clusterdata.NodeRecord
	podCapacity corev1.ResourceList
}

func (n nodeSpec) build() *corev1.Node {
	node := alibaba.NewNode(n.record)
	for name, qty := range n.podCapacity {
		node.Status.Capacity[name] = qty
	}
	clusterdata.FinalizeNodeCapacity(node)
	return node
}
