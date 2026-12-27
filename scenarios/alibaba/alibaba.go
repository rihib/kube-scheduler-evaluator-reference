// Package alibaba is the adapter for the way Alibaba's GPU-sharing scheduler traces
// write GPUs: a count on the node, a share and a count on the Pod, and the GPUs a
// bound Pod holds, all as annotations.
package alibaba

import (
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/adapter"
	"github.com/pfnet/kube-scheduler-evaluator/pkg/definition"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
)

const (
	MilliKey = "alibabacloud.com/gpu-milli"
	CountKey = "alibabacloud.com/gpu-count"
	IndexKey = "alibabacloud.com/gpu-index"
	ModelKey = "alibabacloud.com/gpu-card-model"
)

// The controller MarkAdded gives the ReplicaSets of the tasks an experiment added to the
// trace's own. A record names their job "<namespace>/<addedJobName>".
const (
	addedJobName           = "added-pods"
	addedJobUID  types.UID = "reference-added-pods"
)

// MarkAdded marks rs as a task an experiment added to the trace's own.
func MarkAdded(rs *appsv1.ReplicaSet) {
	rs.OwnerReferences = []metav1.OwnerReference{{
		APIVersion: "reference/v1",
		Kind:       "AddedPods",
		Name:       addedJobName,
		UID:        addedJobUID,
		Controller: ptr.To(true),
	}}
}

// IsAdded reports whether obj is a task an experiment added to the trace's own (MarkAdded).
func IsAdded(obj metav1.Object) bool {
	controller := metav1.GetControllerOf(obj)
	return controller != nil && controller.UID == addedJobUID
}

// IsAddedJobID reports whether jobID is the job_id a record gives a task an experiment
// added to the trace's own (MarkAdded).
func IsAddedJobID(jobID string) bool {
	return strings.HasSuffix(jobID, "/"+addedJobName)
}

// Kind is what the adapter is for, and so the key of its request detail in a record.
const Kind = "gpu"

// GPUMilli is the capacity of one GPU, in the unit of the share a Pod asks for.
const GPUMilli = 1000

// Adapter is the adapter of the annotations above. Its keys are "gpu#<number>", and its
// request detail is the share of each GPU asked for and, when the Pod names one, the GPU
// model it is constrained to, such as {"model":"V100M16","shares":["500","500"]}.
type Adapter struct{}

var _ adapter.Adapter = Adapter{}

func (Adapter) Kind() string { return Kind }

// NodeKeys lists one key for each of the GPUs the node's CountKey annotation names, each
// with the capacity of a whole GPU.
func (Adapter) NodeKeys(n *corev1.Node) (definition.Resources, error) {
	count, err := NodeGPUCount(n)
	if err != nil {
		return definition.Resources{}, err
	}
	capacity := make(map[string]int64, count)
	for i := range count {
		capacity[adapter.Key(Kind, i)] = GPUMilli
	}
	return definition.NewResources(capacity), nil
}

// NodeGPUCount is the number of GPUs the node's CountKey annotation names, 0 for a node
// without the annotation.
func NodeGPUCount(n *corev1.Node) (int, error) {
	raw, ok := n.Annotations[CountKey]
	if !ok {
		return 0, nil
	}
	count, err := strconv.Atoi(raw)
	if err != nil || count < 0 {
		return 0, fmt.Errorf("alibaba: node %s: invalid %s annotation %q", n.Name, CountKey, raw)
	}
	return count, nil
}

func (Adapter) RequestDetail(p *corev1.Pod) (definition.RequestDetail, error) {
	milli, count, err := RequestOf(p.Annotations)
	if err != nil {
		return definition.RequestDetail{}, fmt.Errorf("alibaba: pod %s/%s: %w", p.Namespace, p.Name, err)
	}
	if count == 0 {
		return definition.RequestDetail{}, nil
	}
	shares := make([]string, count)
	for i := range shares {
		shares[i] = strconv.FormatInt(milli, 10)
	}
	detail := map[string]any{"shares": shares}
	if model := p.Annotations[ModelKey]; model != "" {
		detail["model"] = model
	}
	return definition.NewRequestDetail(detail)
}

// ReadDetail reads what a request detail of this adapter asks for: the share of each GPU,
// how many GPUs, and the model the Pod is constrained to ("" for none). All are zero for the
// zero detail.
func ReadDetail(detail definition.RequestDetail) (milli int64, count int, model string, err error) {
	if detail.IsZero() {
		return 0, 0, "", nil
	}
	d, err := decodeDetail(detail)
	if err != nil {
		return 0, 0, "", err
	}
	for i, share := range d.Shares {
		m, err := strconv.ParseInt(share, 10, 64)
		if err != nil {
			return 0, 0, "", fmt.Errorf("alibaba: the share %q is not a number: %w", share, err)
		}
		if i > 0 && m != milli {
			return 0, 0, "", fmt.Errorf("alibaba: the shares %v differ, which this adapter does not read as one share", d.Shares)
		}
		milli = m
	}
	return milli, len(d.Shares), d.Model, nil
}

type requestDetail struct {
	Shares []string `json:"shares"`
	Model  string   `json:"model,omitempty"`
}

func decodeDetail(detail definition.RequestDetail) (requestDetail, error) {
	var d requestDetail
	if err := detail.Decode(&d); err != nil {
		return requestDetail{}, fmt.Errorf("alibaba: the request detail is not one of this adapter's: %w", err)
	}
	if d.Shares == nil {
		return requestDetail{}, fmt.Errorf("alibaba: the request detail %s has no shares", detail.JSON())
	}
	return d, nil
}

// RequestOf reads what a Pod asks for out of its annotations: the share of each GPU
// (1 to GPUMilli) and how many GPUs, 1 when CountKey is absent. Both are 0 for a Pod
// that asks for no GPU.
func RequestOf(annotations map[string]string) (milli int64, count int, err error) {
	milliRaw, hasMilli := annotations[MilliKey]
	countRaw, hasCount := annotations[CountKey]
	if !hasMilli {
		if hasCount {
			return 0, 0, fmt.Errorf("%s is set but %s is missing", CountKey, MilliKey)
		}
		return 0, 0, nil
	}
	milli, err = parseShare(milliRaw)
	if err != nil {
		return 0, 0, err
	}
	count = 1
	if hasCount {
		count, err = strconv.Atoi(countRaw)
		if err != nil || count < 1 {
			return 0, 0, fmt.Errorf("%s %q must be a number of at least 1", CountKey, countRaw)
		}
	}
	return milli, count, nil
}

func parseShare(raw string) (int64, error) {
	milli, err := strconv.ParseInt(raw, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("invalid %s annotation %q: %w", MilliKey, raw, err)
	}
	if milli < 1 || milli > GPUMilli {
		return 0, fmt.Errorf("%s %q must be between 1 and %d", MilliKey, raw, GPUMilli)
	}
	return milli, nil
}

// Allocation reads the GPUs a bound Pod holds, each with the share MilliKey names. A Pod
// that asked for a GPU must carry IndexKey by the time it is bound: reading it as one
// that holds none would let it vanish from the usage the record shows.
func (Adapter) Allocation(p *corev1.Pod) (definition.Resources, error) {
	indexes, milli, err := PlacementOf(p)
	if err != nil {
		return definition.Resources{}, err
	}
	if indexes == nil {
		_, count, err := RequestOf(p.Annotations)
		if err != nil {
			return definition.Resources{}, fmt.Errorf("alibaba: pod %s/%s: %w", p.Namespace, p.Name, err)
		}
		if count > 0 {
			return definition.Resources{}, fmt.Errorf("alibaba: pod %s/%s asks for a GPU but %s is missing", p.Namespace, p.Name, IndexKey)
		}
		return definition.Resources{}, nil
	}
	if countRaw, ok := p.Annotations[CountKey]; ok {
		if count, err := strconv.Atoi(countRaw); err != nil || count != len(indexes) {
			return definition.Resources{}, fmt.Errorf("alibaba: pod %s/%s: %s %q names %d GPUs but %s is %q", p.Namespace, p.Name, IndexKey, p.Annotations[IndexKey], len(indexes), CountKey, countRaw)
		}
	}
	allocation := make(map[string]int64, len(indexes))
	for _, index := range indexes {
		key := adapter.Key(Kind, index)
		if _, dup := allocation[key]; dup {
			return definition.Resources{}, fmt.Errorf("alibaba: pod %s/%s: %s %q names GPU %d more than once", p.Namespace, p.Name, IndexKey, p.Annotations[IndexKey], index)
		}
		allocation[key] = milli
	}
	return definition.NewResources(allocation), nil
}

// PlacementOf reads which GPUs a Pod was placed on and the share of each, from IndexKey
// and MilliKey. indexes is nil for a Pod with no IndexKey: not placed on any GPU yet, or
// not asking for one.
func PlacementOf(p *corev1.Pod) (indexes []int, milli int64, err error) {
	indexRaw, ok := p.Annotations[IndexKey]
	if !ok || indexRaw == "" {
		return nil, 0, nil
	}
	milliRaw, ok := p.Annotations[MilliKey]
	if !ok {
		return nil, 0, fmt.Errorf("alibaba: %s is set but %s is missing on pod %s/%s", IndexKey, MilliKey, p.Namespace, p.Name)
	}
	milli, err = parseShare(milliRaw)
	if err != nil {
		return nil, 0, fmt.Errorf("alibaba: pod %s/%s: %w", p.Namespace, p.Name, err)
	}
	for _, part := range strings.Split(indexRaw, "-") {
		index, err := strconv.Atoi(part)
		if err != nil || index < 0 {
			return nil, 0, fmt.Errorf("alibaba: invalid GPU number %q in %s %q on pod %s/%s", part, IndexKey, indexRaw, p.Namespace, p.Name)
		}
		indexes = append(indexes, index)
	}
	return indexes, milli, nil
}

// Satisfies accepts an allocation that holds, on each of as many GPUs as the request has
// shares, the share the request names.
func (Adapter) Satisfies(detail definition.RequestDetail, allocation definition.Resources) error {
	var want []string
	if !detail.IsZero() {
		d, err := decodeDetail(detail)
		if err != nil {
			return err
		}
		want = d.Shares
	}
	var got []string
	for _, name := range allocation.Names() {
		got = append(got, strconv.FormatInt(allocation.Get(name), 10))
	}
	slices.Sort(want)
	slices.Sort(got)
	if !slices.Equal(want, got) {
		return fmt.Errorf("allocated shares %v do not match the requested shares %v", got, want)
	}
	return nil
}

// WriteAllocation writes the numbers of the GPUs of allocation to IndexKey, in order.
func (Adapter) WriteAllocation(b *corev1.Binding, allocation definition.Resources) error {
	indexes, err := adapter.IndexesOfAll(Kind, allocation)
	if err != nil {
		return fmt.Errorf("alibaba: %w", err)
	}
	if len(indexes) == 0 {
		return nil
	}
	parts := make([]string, len(indexes))
	for i, index := range indexes {
		parts[i] = strconv.Itoa(index)
	}
	if b.Annotations == nil {
		b.Annotations = make(map[string]string, 1)
	}
	b.Annotations[IndexKey] = strings.Join(parts, "-")
	return nil
}

// Choose picks the GPUs for detail out of the GPUs free names. A request for a share of
// one GPU (a count of 1 and a share below a whole GPU) takes the GPU with the smallest
// free share that still fits, the lowest number among equals. Any other request takes
// the lowest-numbered GPUs that are entirely free, as many as it asks for.
func (Adapter) Choose(free definition.Resources, detail definition.RequestDetail) (definition.Resources, bool, error) {
	if detail.IsZero() {
		return definition.Resources{}, true, nil
	}
	milli, count, _, err := ReadDetail(detail)
	if err != nil {
		return definition.Resources{}, false, err
	}
	gpus, err := freeGPUs(free)
	if err != nil {
		return definition.Resources{}, false, err
	}
	if count == 1 && milli < GPUMilli {
		best := -1
		for i, g := range gpus {
			if g.free >= milli && (best == -1 || g.free < gpus[best].free) {
				best = i
			}
		}
		if best == -1 {
			return definition.Resources{}, false, nil
		}
		return definition.NewResources(map[string]int64{gpus[best].key: milli}), true, nil
	}
	chosen := make(map[string]int64, count)
	for _, g := range gpus {
		if g.free == GPUMilli {
			chosen[g.key] = milli
			if len(chosen) == count {
				return definition.NewResources(chosen), true, nil
			}
		}
	}
	return definition.Resources{}, false, nil
}

type gpu struct {
	key   string
	index int
	free  int64
}

func freeGPUs(free definition.Resources) ([]gpu, error) {
	indexes, err := adapter.IndexesOf(Kind, free)
	if err != nil {
		return nil, fmt.Errorf("alibaba: %w", err)
	}
	gpus := make([]gpu, len(indexes))
	for i, index := range indexes {
		key := adapter.Key(Kind, index)
		gpus[i] = gpu{key: key, index: index, free: free.Get(key)}
	}
	return gpus, nil
}
