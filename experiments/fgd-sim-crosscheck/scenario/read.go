package scenario

import (
	"errors"
	"fmt"
	"io"

	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/alibaba"
	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/clusterdata"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/yaml"
)

const mebibyte = 1 << 20

func decodeAll[T any](r io.Reader, nameOf func(*T) string) ([]*T, error) {
	decoder := yaml.NewYAMLOrJSONDecoder(r, 4096)
	var objects []*T
	for {
		var obj T
		err := decoder.Decode(&obj)
		if errors.Is(err, io.EOF) {
			return objects, nil
		}
		if err != nil {
			return nil, err
		}
		if nameOf(&obj) != "" {
			objects = append(objects, &obj)
		}
	}
}

func readNodes(r io.Reader) ([]nodeSpec, error) {
	nodes, err := decodeAll(r, func(n *corev1.Node) string { return n.Name })
	if err != nil {
		return nil, fmt.Errorf("scenario: the node file is not a list of nodes: %w", err)
	}
	specs := make([]nodeSpec, len(nodes))
	for i, n := range nodes {
		count := n.Status.Capacity[corev1.ResourceName(alibaba.CountKey)]
		specs[i] = nodeSpec{
			record: clusterdata.NodeRecord{
				Name:      n.Name,
				CPUMilli:  n.Status.Capacity.Cpu().MilliValue(),
				MemoryMiB: n.Status.Capacity.Memory().Value() / mebibyte,
				GPUCount:  count.Value(),
				Model:     n.Labels[alibaba.ModelKey],
			},
			podCapacity: corev1.ResourceList{corev1.ResourcePods: n.Status.Capacity[corev1.ResourcePods]},
		}
	}
	return specs, nil
}

func readPods(r io.Reader) ([]clusterdata.PodRecord, error) {
	pods, err := decodeAll(r, func(p *corev1.Pod) string { return p.Name })
	if err != nil {
		return nil, fmt.Errorf("scenario: the pod file is not a list of pods: %w", err)
	}
	records := make([]clusterdata.PodRecord, len(pods))
	for i, p := range pods {
		milli, count, err := alibaba.RequestOf(p.Annotations)
		if err != nil {
			return nil, fmt.Errorf("scenario: pod %s: %w", p.Name, err)
		}
		record := clusterdata.PodRecord{
			Name:     p.Name,
			GPUCount: int64(count),
			GPUMilli: milli,
			GPUSpec:  p.Annotations[alibaba.ModelKey],
		}
		for _, c := range p.Spec.Containers {
			record.CPUMilli += c.Resources.Requests.Cpu().MilliValue()
			record.MemoryMiB += c.Resources.Requests.Memory().Value() / mebibyte
		}
		records[i] = record
	}
	return records, nil
}
