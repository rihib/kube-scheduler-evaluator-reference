package fgd

import (
	"sync"

	"k8s.io/apimachinery/pkg/types"

	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/fragmentation"
)

// kube-scheduler assumes a Pod (adding it to the scheduler's cache, which backs
// future nodeInfo.Pods) and moves on to the next Pod's scheduling cycle before that
// Pod's Bind actually runs: Bind is dispatched to its own goroutine
// (k8s.io/kubernetes@v1.32.7/pkg/scheduler/schedule_one.go, "bind the pod to its host
// asynchronously"), and only Bind (gpuSharePlugin.Bind) writes the gpu-index
// annotation. So a second Pod's Filter/Reserve/Score can run, and see the first Pod in
// nodeInfo.Pods, before that first Pod's GPU choice is visible on its own annotations
// at all — without this table, nodeState (below) would treat the first Pod's
// chosen GPU(s) as still fully free, and the second Pod could be given (part of) the
// very same GPU share, overcommitting it.
//
// An entry must not be dropped any earlier than keepOnly: writing the annotation
// in Bind does not make it visible to the plugins, which read Pods out of
// kube-scheduler's cache, and the cache only picks the written annotation up when the
// informer delivers the updated Pod — several goroutine hand-offs after Bind returns.
// Dropping the entry in a PostBind (which runs in Bind's own goroutine, before any of
// that) would leave the Pod's GPU choice invisible to the scheduling cycles that run in
// between: neither on its own annotation nor in this table, so a second Pod could be
// given the very same GPU share.
type pendingGPUAllocations struct {
	mu    sync.Mutex
	byKey map[pendingAllocationKey]gpuAllocation

	// settled keeps, by node name, the state of a node on which every Pod's GPU choice is
	// on its own annotations. Such a state depends on the NodeInfo alone, and kube-scheduler
	// gives a NodeInfo a new Generation whenever it changes.
	settled sync.Map
}

type settledState struct {
	generation int64
	state      fragmentation.NodeState
}

type pendingAllocationKey struct {
	node string
	pod  types.UID
}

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

func (p *pendingGPUAllocations) keepOnly(node string, stillPending map[types.UID]struct{}) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for key := range p.byKey {
		if key.node != node {
			continue
		}
		if _, ok := stillPending[key.pod]; !ok {
			delete(p.byKey, key)
		}
	}
}

func (p *pendingGPUAllocations) get(node string, podUID types.UID) (gpuAllocation, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	a, ok := p.byKey[pendingAllocationKey{node, podUID}]
	return a, ok
}
