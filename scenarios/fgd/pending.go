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
//
// Entries are removed once they stop being "pending": Unreserve, if Reserve's choice
// is abandoned before Bind, and otherwise keepOnly, called by settlePendingAllocations
// with exactly the Pods a node still needs an entry for. An entry must not be dropped
// any earlier than that (round2 レビューの correctness Must): writing the annotation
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

// keepOnly drops every entry for node except those for the Pods in stillPending, the
// Pods that node's own scheduler-cache view still shows without a GPU index annotation
// of their own. It is how an entry stops being pending without Unreserve: the Pod's
// annotation became visible (so gpuAllocationOf answers for it from now on), or the Pod
// left the node entirely (completed and deleted, or placed elsewhere).
//
// Driving the removal off that view, rather than off a Bind-time hook, is what keeps
// the table from being emptied too early (pendingGPUAllocations' doc comment) while
// still bounding it: a node's entries can only outlive their Pods until the next
// scheduling cycle that scores or reserves that node (settlePendingAllocations).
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
