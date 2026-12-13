package tiebreak

import (
	"context"
	"fmt"
	"testing"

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

func scoreFirstNodeOfCluster(t *testing.T, rule Rule, nodeCount int) []*framework.Status {
	t.Helper()
	nodes := make([]*v1.Node, nodeCount)
	for i := range nodes {
		nodes[i] = &v1.Node{ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("node-%d", i)}}
	}
	handle := snapshotHandle{snapshot: schedulercache.NewSnapshot(nil, nodes)}
	registry := rule.Registry()
	if len(registry) == 0 {
		t.Fatal("the rule's Registry has no score plugin")
	}
	var statuses []*framework.Status
	for _, factory := range registry {
		plugin, err := factory(context.Background(), nil, handle)
		if err != nil {
			t.Fatalf("building a score plugin: %v", err)
		}
		_, status := plugin.(framework.ScorePlugin).Score(context.Background(), framework.NewCycleState(), &v1.Pod{}, "node-0")
		statuses = append(statuses, status)
	}
	return statuses
}

func TestRule_RefusesToRankMoreNodesThanTheScoreItBreaksTiesOfCanOrder(t *testing.T) {
	for name, rule := range map[string]Rule{"by seed": BySeed(7), "by name": ByName()} {
		for _, status := range scoreFirstNodeOfCluster(t, rule, 10001) {
			if status.IsSuccess() {
				t.Errorf("%s: scoring a cluster of 10001 nodes succeeded, want an error: the ranks of 10001 nodes add up to at least one score step, so the order of (score, rank) would break", name)
			}
		}
	}
}

func TestRule_RanksTenThousandNodes(t *testing.T) {
	for name, rule := range map[string]Rule{"by seed": BySeed(7), "by name": ByName()} {
		for _, status := range scoreFirstNodeOfCluster(t, rule, 10000) {
			if !status.IsSuccess() {
				t.Errorf("%s: scoring a cluster of 10000 nodes failed with %v, want success: 10000 ranks still fit within one score step", name, status.AsError())
			}
		}
	}
}

func TestRule_AnUnsetRuleWithoutAPrimaryScoreHasNoScorePlugin(t *testing.T) {
	if got := (Rule{}).ScorePlugins(""); len(got) != 0 {
		t.Errorf("ScorePlugins(\"\") of an unset rule = %v, want none", got)
	}
}
