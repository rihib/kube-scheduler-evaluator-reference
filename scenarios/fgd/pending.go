package fgd

import (
	"sync"

	"k8s.io/apimachinery/pkg/types"
)

// pendingGPUAllocations tracks GPU choices Reserve has made but that are not yet
// visible on the Pod's own annotations.
//
// kube-scheduler assumes a Pod (adding it to the scheduler's cache, which backs
// future nodeInfo.Pods) and moves on to the next Pod's scheduling cycle before that
// Pod's Bind actually runs: Bind is dispatched to its own goroutine
// (k8s.io/kubernetes@v1.32.7/pkg/scheduler/schedule_one.go, "bind the pod to its host
// asynchronously"), and only Bind (gpuSharePlugin.Bind) writes the gpu-index
// annotation. So a second Pod's Filter/Reserve/Score can run, and see the first Pod in
// nodeInfo.Pods, before that first Pod's GPU choice is visible on its own annotations
// at all — without this table, nodeStateFromNodeInfo would treat the first Pod's
// chosen GPU(s) as still fully free, and the second Pod could be given (part of) the
// very same GPU share, overcommitting it.
//
// It is created once per run (Registry) and shared by both plugins (gpuSharePlugin,
// fgdScorePlugin), the same way dist is: every plugin that computes a Node's free GPU
// share must agree on what is already spoken for, even before it is annotated.
// Entries are removed once they stop being "pending": Unreserve, if Reserve's choice
// is abandoned before Bind; PostBind, once Bind has made the same choice visible on
// the Pod's own annotation (gpuAllocationOf reads that from then on instead).
type pendingGPUAllocations struct {
	mu    sync.Mutex
	byKey map[pendingAllocationKey]gpuAllocation
}

type pendingAllocationKey struct {
	node string
	pod  types.UID
}

// gpuAllocation is one Pod's chosen GPU indexes and the share of each (every index
// gets the same share, the same way gpuAllocationOf reads it back from annotations).
type gpuAllocation struct {
	indexes []int
	milli   int64
}

func newPendingGPUAllocations() *pendingGPUAllocations {
	return &pendingGPUAllocations{byKey: make(map[pendingAllocationKey]gpuAllocation)}
}

func (p *pendingGPUAllocations) set(node string, podUID types.UID, indexes []int, milli int64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.byKey[pendingAllocationKey{node, podUID}] = gpuAllocation{indexes: indexes, milli: milli}
}

func (p *pendingGPUAllocations) delete(node string, podUID types.UID) {
	p.mu.Lock()
	defer p.mu.Unlock()
	delete(p.byKey, pendingAllocationKey{node, podUID})
}

func (p *pendingGPUAllocations) get(node string, podUID types.UID) (gpuAllocation, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	a, ok := p.byKey[pendingAllocationKey{node, podUID}]
	return a, ok
}
