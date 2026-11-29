package tetris

import (
	"context"
	"testing"
	"time"

	"github.com/pfnet/kube-scheduler-evaluator/pkg/definition"
)

func podKey(name string) definition.PodKey {
	return definition.PodKey{Namespace: "default", Name: name}
}

func bindOf(t *testing.T, d definition.Decision) definition.Bind {
	t.Helper()
	b, ok := d.(definition.Bind)
	if !ok {
		t.Fatalf("decision = %#v, want a definition.Bind", d)
	}
	return b
}

// completedOf builds a definition.CompletedPod of req that ran for duration, starting
// at time zero (units/U06.md Implementation Decisions: "完了した Pod の実行時間は、
// 状態の写しの、開始と終了の仮想時刻から求める").
func completedOf(req definition.Request, duration time.Duration) definition.CompletedPod {
	start := time.Unix(0, 0)
	return definition.CompletedPod{Request: req, StartedAt: start, FinishedAt: start.Add(duration)}
}

// TestSchedule_PicksHigherAlignmentMinusEpsilonTimesWorkOverHigherAlignmentAlone covers
// units/U06.md Implementation Decisions "a − ε·p が最大のものを置く": the Pod with the
// higher alignment (a) alone must lose to the Pod whose much smaller estimated
// remaining work (p) gives it the higher a − ε·p, once ε (the candidates' mean a over
// mean p) weighs p in.
func TestSchedule_PicksHigherAlignmentMinusEpsilonTimesWorkOverHigherAlignmentAlone(t *testing.T) {
	node := definition.Node{
		Name:     "n",
		Capacity: definition.Resources{MilliCPU: 1000},
		Free:     definition.Resources{MilliCPU: 1000},
		FreePods: 10,
	}
	reqHighAlignment := definition.Request{MilliCPU: 600} // a = 0.6
	reqLowAlignment := definition.Request{MilliCPU: 500}  // a = 0.5, but far less estimated work

	s := definition.ClusterState{
		Nodes: []definition.Node{node},
		Pending: []definition.PendingPod{
			{Key: podKey("high-alignment"), Request: reqHighAlignment},
			{Key: podKey("low-alignment"), Request: reqLowAlignment},
		},
		Completed: []definition.CompletedPod{
			completedOf(reqHighAlignment, 100*time.Second), // p = 0.6 * 100 = 60
			completedOf(reqLowAlignment, 1*time.Second),    // p = 0.5 * 1 = 0.5
		},
	}

	decisions, err := Scheduler{}.Schedule(context.Background(), s)
	if err != nil {
		t.Fatalf("Schedule: %v", err)
	}
	if len(decisions) != 1 {
		t.Fatalf("got %d decisions, want 1 (the node has room for only one of the two requests): %+v", decisions, decisions)
	}
	if got := bindOf(t, decisions[0]).Pod; got != podKey("low-alignment") {
		t.Errorf("placed %v, want the low-alignment pod (its much smaller estimated work wins once ε·p is subtracted)", got)
	}
}
