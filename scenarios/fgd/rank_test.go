package fgd

import (
	"context"
	"fmt"
	"testing"

	"github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/tiebreak"

	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	schedulercache "k8s.io/kubernetes/pkg/scheduler/backend/cache"
	"k8s.io/kubernetes/pkg/scheduler/framework"
)

type snapshotHandle struct {
	framework.Handle
	snapshot framework.SharedLister
}

func (h snapshotHandle) SnapshotSharedLister() framework.SharedLister { return h.snapshot }

func scoreFirstNodeOfCluster(t *testing.T, nodeCount int) *framework.Status {
	t.Helper()
	nodes := make([]*v1.Node, nodeCount)
	for i := range nodes {
		nodes[i] = &v1.Node{ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("node-%d", i)}}
	}
	handle := snapshotHandle{snapshot: schedulercache.NewSnapshot(nil, nodes)}
	factory, ok := Registry(nil, Options{TieBreak: tiebreak.BySeed(7)})[tiebreak.LowName]
	if !ok {
		t.Fatalf("Registry has no %s plugin for Options{TieBreak: tiebreak.BySeed(7)}", tiebreak.LowName)
	}
	plugin, err := factory(context.Background(), nil, handle)
	if err != nil {
		t.Fatalf("building %s: %v", tiebreak.LowName, err)
	}
	_, status := plugin.(framework.ScorePlugin).Score(context.Background(), framework.NewCycleState(), &v1.Pod{}, "node-0")
	return status
}

func TestRankScore_RefusesToRankMoreNodesThanOneFGDScoreCanOrder(t *testing.T) {
	status := scoreFirstNodeOfCluster(t, 10001)

	if status.IsSuccess() {
		t.Errorf("scoring a cluster of 10001 nodes succeeded, want an error: the ranks of 10001 nodes add up to at least one FGD score, so the order of (FGD score, rank) would break")
	}
}

func TestRankScore_RanksTenThousandNodes(t *testing.T) {
	status := scoreFirstNodeOfCluster(t, 10000)

	if !status.IsSuccess() {
		t.Errorf("scoring a cluster of 10000 nodes failed with %v, want success: 10000 ranks still fit within one FGD score", status.AsError())
	}
}
